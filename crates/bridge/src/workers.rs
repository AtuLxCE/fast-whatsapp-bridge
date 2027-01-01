use crate::{App, api, routing};
use bridge_core::{Outgoing, sign};
use bridge_store::{self as store, Job};
use bridge_whatsapp::{Provider, SendResult, Status};
use chrono::{Duration, Utc};
use serde::Deserialize;
use std::time::Duration as StdDuration;
use tokio::{sync::watch, task::JoinHandle};
use uuid::Uuid;

pub fn start(app: &App, stop: watch::Receiver<bool>) -> Vec<JoinHandle<()>> {
    let mut tasks = Vec::new();
    for (kind, count) in [
        ("ingress", 1),
        ("inbound", 8),
        ("callback", 8),
        ("send", 8),
        ("status", 2),
    ] {
        for _ in 0..count {
            tasks.push(tokio::spawn(run(app.clone(), kind, stop.clone())));
        }
    }
    tasks.push(tokio::spawn(maintenance(app.clone(), stop)));
    tasks
}

async fn maintenance(app: App, mut stop: watch::Receiver<bool>) {
    let mut ticker = tokio::time::interval(StdDuration::from_secs(5));
    let mut ticks = 0;
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = ticker.tick() => {
                if store::expire_sends(&app.db).await.is_err() {
                    tracing::warn!("send lease maintenance failed");
                }
                if ticks % 12 == 0 && prune(&app).await.is_err() {
                    tracing::warn!("database cleanup failed");
                }
                ticks += 1;
            }
        }
    }
}

async fn prune(app: &App) -> Result<(), sqlx::Error> {
    for statement in [
        "DELETE FROM rate_limits WHERE bucket < floor(extract(epoch FROM now())/60)::bigint-60",
        "DELETE FROM selections WHERE expires_at < now()",
        "DELETE FROM invitations WHERE expires_at < now()-interval '7 days'",
        "DELETE FROM jobs WHERE id IN (SELECT id FROM jobs WHERE state='done' AND completed_at < now()-interval '8 days' LIMIT 10000)",
    ] {
        sqlx::query(statement).execute(&app.db).await?;
    }
    Ok(())
}

async fn run(app: App, kind: &'static str, mut stop: watch::Receiver<bool>) {
    let mut delay = StdDuration::from_millis(2);
    while !*stop.borrow() {
        // Register before polling PostgreSQL so an enqueue cannot lose the wakeup.
        let wake = app.wake.for_kind(kind).notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        match process_one(&app, kind).await {
            Ok(true) => {
                delay = StdDuration::from_millis(2);
                continue;
            }
            Ok(false) => (),
            Err(_) => {
                tracing::warn!(kind, "queue operation failed");
                delay = StdDuration::from_millis(500);
            }
        }
        tokio::select! {
            _ = stop.changed() => break,
            _ = wake => (),
            _ = tokio::time::sleep(delay) => (),
        }
        delay = (delay * 2).min(StdDuration::from_millis(100));
    }
}

async fn process_one(app: &App, kind: &str) -> anyhow::Result<bool> {
    if kind == "ingress" {
        return api::promote_webhooks(app).await;
    }
    if kind == "inbound" {
        return routing::route_next(app).await;
    }
    let Some(job) = store::claim(&app.db, kind).await? else {
        return Ok(false);
    };
    let result = match kind {
        "callback" => callback(app, &job).await,
        "send" => send(app, &job).await,
        _ => status(app, &job).await,
    };
    if result.is_err() {
        tracing::warn!(kind, job_id = job.id, "job processing failed");
        if kind != "send" {
            retry(app, &job, "internal processing failure", 8).await?;
        }
    }
    Ok(true)
}

async fn retry(app: &App, job: &Job, reason: &str, maximum: i32) -> anyhow::Result<()> {
    let mut tx = app.db.begin().await?;
    if store::owns(&mut tx, job).await? {
        store::retry(&mut tx, job, reason, maximum).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn callback(app: &App, job: &Job) -> anyhow::Result<()> {
    let app_id = job
        .app_id
        .ok_or_else(|| anyhow::anyhow!("callback without application"))?;
    let conversation = serde_json::from_value(job.payload["conversation_id"].clone())?;
    let mut failure = None;
    if app_authorized(app, app_id, conversation).await? {
        let target = store::application(&app.db, app_id).await?;
        let bytes = serde_json::to_vec(&job.payload)?;
        let timestamp = Utc::now().timestamp().to_string();
        let signature = sign(
            &target.callback_secret,
            &[timestamp.as_bytes(), b".", &bytes],
        );
        match app
            .client
            .post(crate::callback_url(&target.callback_url)?)
            .header("content-type", "application/json")
            .header("x-bridge-timestamp", &timestamp)
            .header("x-bridge-signature", format!("sha256={signature}"))
            .body(bytes)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => (),
            Ok(response)
                if response.status().is_server_error()
                    || matches!(response.status().as_u16(), 408 | 425 | 429) =>
            {
                failure = Some(("retryable callback response", true));
            }
            Ok(_) => failure = Some(("callback refused event", false)),
            Err(_) => failure = Some(("callback transport error", true)),
        }
    }
    let mut tx = app.db.begin().await?;
    if store::owns(&mut tx, job).await? {
        match failure {
            Some((reason, true)) => {
                store::retry(&mut tx, job, reason, 8).await?;
            }
            Some((reason, false)) => store::finish(&mut tx, job, "dead", Some(reason)).await?,
            None => store::finish(&mut tx, job, "done", None).await?,
        }
    }
    tx.commit().await?;
    Ok(())
}

async fn app_authorized(app: &App, app_id: Uuid, conversation: Uuid) -> anyhow::Result<bool> {
    Ok(store::authorized(&app.db, app_id, conversation).await?)
}

#[derive(Deserialize)]
struct SendJob {
    id: Uuid,
    wire: Outgoing,
}

#[derive(sqlx::FromRow)]
struct Recipient {
    channel: String,
    phone: Option<String>,
    bsuid: Option<String>,
    last_inbound: chrono::DateTime<Utc>,
    app_id: Option<Uuid>,
    conversation_id: Option<Uuid>,
    current: bool,
}

async fn send(app: &App, job: &Job) -> anyhow::Result<()> {
    let data: SendJob = serde_json::from_value(job.payload.clone())?;
    let recipient: Recipient = sqlx::query_as("SELECT m.channel,i.phone,i.bsuid,i.last_inbound,m.app_id,m.conversation_id,
        EXISTS(SELECT 1 FROM sessions s WHERE s.identity_id=i.id AND s.conversation_id=m.conversation_id) AS current
        FROM messages m JOIN identities i ON i.id=m.identity_id WHERE m.id=$1")
        .bind(data.id).fetch_one(&app.db).await?;
    let authorized = match (recipient.app_id, recipient.conversation_id) {
        (Some(owner), Some(conversation)) => {
            recipient.current && app_authorized(app, owner, conversation).await?
        }
        (None, Some(_)) => recipient.current,
        (None, None) => true,
        _ => false,
    };
    let (outcome, detail) = if !authorized
        || recipient.channel != app.channel
        || recipient.last_inbound + Duration::hours(24) <= Utc::now()
    {
        (
            SendResult::Rejected,
            Some("conversation no longer available"),
        )
    } else if recipient.phone.is_none() && recipient.bsuid.is_none() {
        (SendResult::Rejected, Some("recipient unavailable"))
    } else {
        (
            app.provider
                .send(
                    recipient.phone.as_deref().unwrap_or_default(),
                    recipient.bsuid.as_deref(),
                    data.id,
                    &data.wire,
                )
                .await,
            None,
        )
    };
    if let SendResult::Accepted(provider_id) = &outcome {
        let simulator_wire =
            matches!(app.provider, Provider::Simulator).then_some(sqlx::types::Json(&data.wire));
        sqlx::query("WITH finished AS (
            UPDATE jobs SET state='done',lease_until=NULL,last_error=NULL,completed_at=now(),payload='{}'::jsonb
            WHERE id=$1 AND attempts=$2 AND state='pending' AND lease_until>now() RETURNING id
        ) UPDATE messages SET provider_id=COALESCE(provider_id,$4),
            status=CASE WHEN status IN('queued','unknown') THEN 'sent' ELSE status END,
            simulator_wire=COALESCE($5,simulator_wire)
            WHERE id=$3 AND EXISTS(SELECT 1 FROM finished)")
            .bind(job.id).bind(job.attempts).bind(data.id).bind(provider_id).bind(simulator_wire)
            .execute(&app.db).await?;
        return Ok(());
    }
    let mut tx = app.db.begin().await?;
    if !store::owns(&mut tx, job).await? {
        return Ok(());
    }
    match outcome {
        SendResult::Accepted(_) => unreachable!("accepted send handled above"),
        SendResult::Retry => {
            if !store::retry(&mut tx, job, "provider temporarily unavailable", 8).await? {
                mark(&mut tx, data.id, "failed").await?;
            }
        }
        SendResult::Rejected => {
            mark(&mut tx, data.id, "failed").await?;
            store::finish(
                &mut tx,
                job,
                "dead",
                detail.or(Some("provider rejected send")),
            )
            .await?;
        }
        SendResult::Unknown => {
            mark(&mut tx, data.id, "unknown").await?;
            store::finish(&mut tx, job, "dead", Some("send outcome unknown")).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

async fn mark(tx: &mut sqlx::PgConnection, id: Uuid, state: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE messages SET status=$2 WHERE id=$1 AND status='queued'")
        .bind(id)
        .bind(state)
        .execute(tx)
        .await?;
    Ok(())
}

async fn status(app: &App, job: &Job) -> anyhow::Result<()> {
    let Status {
        provider_id,
        correlation,
        status,
    } = serde_json::from_value(job.payload.clone())?;
    let mut tx = app.db.begin().await?;
    if !store::owns(&mut tx, job).await? {
        return Ok(());
    }
    let updated = sqlx::query(
        "UPDATE messages SET provider_id=COALESCE(provider_id,$2),
        status=CASE
            WHEN status='read' THEN status
            WHEN $3='read' THEN $3
            WHEN status='delivered' THEN status
            WHEN $3='delivered' THEN $3
            WHEN status='failed' THEN status
            ELSE $3 END
        WHERE channel=$1 AND (provider_id=$2 OR (id=$4 AND provider_id IS NULL))",
    )
    .bind(&app.channel)
    .bind(provider_id)
    .bind(status)
    .bind(correlation)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if updated == 0 {
        store::retry(&mut tx, job, "unmatched provider status", 5).await?;
    } else {
        store::finish(&mut tx, job, "done", None).await?;
    }
    tx.commit().await?;
    Ok(())
}
