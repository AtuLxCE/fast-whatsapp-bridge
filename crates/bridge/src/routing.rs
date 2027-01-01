mod batch;

use crate::App;
use bridge_core::{Choice, Incoming, MessageEvent, Outgoing, digest};
use bridge_store::{self as store, Job, Membership, NewMessage, Session};
use bridge_whatsapp::Inbound;
use chrono::{Duration, Utc};
use serde::Deserialize;
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

#[derive(Deserialize)]
struct Payload {
    identity: Uuid,
    message: Inbound,
}

enum Routed {
    None,
    Reply,
    Callback,
}

pub async fn lock_identity(tx: &mut PgConnection, identity: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT id FROM identities WHERE id=$1 FOR UPDATE")
        .bind(identity)
        .execute(tx)
        .await?;
    Ok(())
}

pub async fn route_next(app: &App) -> anyhow::Result<bool> {
    let mut tx = app.db.begin().await?;
    let jobs = store::lock_inbound(&mut tx, 32).await?;
    let Some(job) = jobs.first() else {
        tx.rollback().await?;
        return Ok(false);
    };
    let simple: Vec<_> = jobs
        .iter()
        .map_while(|job| {
            let payload: Payload = serde_json::from_value(job.payload.clone()).ok()?;
            batch::compatible(&payload).then_some((job, payload))
        })
        .collect();

    if simple.len() > 1 {
        match batch::route(app, &mut tx, simple).await {
            Ok(result) if !result.accepted.is_empty() => {
                tx.commit().await?;
                let now = Utc::now();
                for accepted_at in result.accepted {
                    observe_routing(app, now, accepted_at);
                }
                if result.replies {
                    app.wake.send.notify_waiters();
                }
                if result.callbacks {
                    app.wake.callback.notify_waiters();
                }
                return Ok(true);
            }
            Ok(_) => (),
            Err(_) => {
                tracing::warn!(job_id = job.id, "routing batch rolled back");
            }
        }
        tx.rollback().await?;
        let mut tx = app.db.begin().await?;
        let jobs = store::lock_inbound(&mut tx, 1).await?;
        if let Some(job) = jobs.first() {
            return finish_individual(app, tx, job).await;
        }
        return Ok(false);
    }
    finish_individual(app, tx, job).await
}

async fn finish_individual(
    app: &App,
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    job: &Job,
) -> anyhow::Result<bool> {
    // Roll back one job's domain changes before scheduling its retry. The
    // outer transaction keeps the queue row locked throughout.
    let mut attempt = tx.begin().await?;
    let routed = match route(app, &mut attempt, job).await {
        Ok(routed) => {
            attempt.commit().await?;
            routed
        }
        Err(_) => {
            tracing::warn!(job_id = job.id, "inbound job processing failed");
            attempt.rollback().await?;
            store::record_inbound_failure(&mut tx, job).await?;
            tx.commit().await?;
            return Ok(true);
        }
    };
    store::finish(&mut tx, job, "done", None).await?;
    tx.commit().await?;
    observe_routing(app, Utc::now(), job.accepted_at);
    match routed {
        Routed::Reply => app.wake.send.notify_one(),
        Routed::Callback => app.wake.callback.notify_one(),
        Routed::None => (),
    }
    Ok(true)
}

fn observe_routing(app: &App, now: chrono::DateTime<Utc>, accepted_at: chrono::DateTime<Utc>) {
    if let Ok(elapsed) = (now - accepted_at).to_std() {
        app.metrics.routing.observe(elapsed);
    }
}

fn is_control(text: &str) -> bool {
    matches!(text, "/logout" | "/switch")
        || text.starts_with("/switch ")
        || text.starts_with("/join ")
}

fn window_timestamp(
    now: chrono::DateTime<Utc>,
    at: chrono::DateTime<Utc>,
) -> Option<chrono::DateTime<Utc>> {
    if at <= now + Duration::minutes(5) && at > now - Duration::hours(24) {
        Some(at.min(chrono::DateTime::from_timestamp_secs(now.timestamp()).expect("current time")))
    } else {
        None
    }
}

fn help_text(app: &App) -> String {
    format!(
        "Use /switch to choose a workspace or /logout to end your session. Ask your administrator for a WhatsApp invitation. Support: {}",
        app.support
    )
}

fn no_session_text() -> &'static str {
    "Use /switch to choose a workspace. If you have no access, ask your administrator for an invitation."
}

fn supported_types_text() -> &'static str {
    "This service supports text and menu selections. Use /help for assistance."
}

async fn route(app: &App, tx: &mut PgConnection, job: &Job) -> anyhow::Result<Routed> {
    let payload: Payload = serde_json::from_value(job.payload.clone())?;
    if let Some(at) = window_timestamp(Utc::now(), payload.message.at) {
        lock_identity(tx, payload.identity).await?;
        let applied = sqlx::query(
            "UPDATE identities SET last_inbound=GREATEST(last_inbound,$2)
            WHERE id=$1 AND NOT EXISTS (
                SELECT 1 FROM sessions WHERE identity_id=$1 AND activated_at>$3
            )",
        )
        .bind(payload.identity)
        .bind(at)
        .bind(payload.message.at)
        .execute(&mut *tx)
        .await?;
        if applied.rows_affected() != 0 {
            return handle(app, tx, payload).await;
        }
    }
    Ok(Routed::None)
}

async fn handle(app: &App, tx: &mut PgConnection, payload: Payload) -> anyhow::Result<Routed> {
    let identity = payload.identity;
    let message = payload.message;
    if let Incoming::Text { text } = &message.message {
        let text = text.trim();
        if let Some(code) = text.strip_prefix("/join ") {
            return join(app, tx, identity, &message, code.trim()).await;
        }
        match text {
            "/help" | "/start" => {
                return say(app, tx, identity, None, Outgoing::text(help_text(app))).await;
            }
            "/logout" => {
                store::session(tx, identity, None).await?;
                return say(
                    app,
                    tx,
                    identity,
                    None,
                    Outgoing::text("Signed out. Use /switch to choose an authorized workspace."),
                )
                .await;
            }
            _ => (),
        }
        if text == "/switch" || text.starts_with("/switch ") {
            let page = text
                .strip_prefix("/switch ")
                .and_then(|p| p.parse::<usize>().ok())
                .unwrap_or(1);
            let memberships = store::memberships(tx, identity).await?;
            let session = match store::active_session(tx, identity).await? {
                Some(session) => session.conversation_id,
                None => store::session(tx, identity, None).await?,
            };
            return menu(app, tx, identity, session, &memberships, page).await;
        }
    }
    let session = store::active_session(tx, identity).await?;
    match message.message {
        Incoming::Selection { id } => {
            let Some(session) = session else {
                return stale(app, tx, identity).await;
            };
            let Some(token) = id.parse::<Uuid>().ok() else {
                return stale(app, tx, identity).await;
            };
            let Some((choice, owner)) =
                store::take_selection(tx, identity, session.conversation_id, token).await?
            else {
                return stale(app, tx, identity).await;
            };
            match owner {
                None => select_workspace(app, tx, identity, session, &choice).await,
                Some(app_id) => {
                    forward(
                        app,
                        tx,
                        identity,
                        session,
                        message.at,
                        Incoming::Selection { id: choice },
                        Some(app_id),
                    )
                    .await
                }
            }
        }
        Incoming::Text { text } => {
            let Some(session) = session else {
                return no_session(app, tx, identity).await;
            };
            forward(
                app,
                tx,
                identity,
                session,
                message.at,
                Incoming::Text { text },
                None,
            )
            .await
        }
        Incoming::Unsupported => {
            say(
                app,
                tx,
                identity,
                None,
                Outgoing::text(supported_types_text()),
            )
            .await
        }
    }
}

async fn forward(
    app: &App,
    tx: &mut PgConnection,
    identity: Uuid,
    session: Session,
    at: chrono::DateTime<Utc>,
    incoming: Incoming,
    owner: Option<Uuid>,
) -> anyhow::Result<Routed> {
    let membership: Option<(Uuid, Uuid, String)> = sqlx::query_as(
        "SELECT t.app_id,t.id,m.user_id FROM memberships m JOIN tenants t ON t.id=m.tenant_id
        WHERE m.id=$1 AND m.identity_id=$2 AND m.active",
    )
    .bind(session.membership_id)
    .bind(identity)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((app_id, tenant_id, user_id)) = membership else {
        return no_session(app, tx, identity).await;
    };
    if owner.is_some_and(|owner| owner != app_id) {
        return stale(app, tx, identity).await;
    }
    let event = MessageEvent {
        version: "1",
        event: "message.received",
        event_id: Uuid::new_v4(),
        tenant_id,
        user_id,
        conversation_id: session.conversation_id,
        received_at: at,
        message: incoming,
    };
    store::enqueue(
        tx,
        "callback",
        &session.conversation_id.to_string(),
        Some(app_id),
        None,
        serde_json::to_value(event)?,
    )
    .await?;
    Ok(Routed::Callback)
}

async fn join(
    app: &App,
    tx: &mut PgConnection,
    identity: Uuid,
    message: &Inbound,
    code: &str,
) -> anyhow::Result<Routed> {
    let candidate: Option<(Uuid, Uuid, String, String, Option<Uuid>)> = sqlx::query_as(
        "SELECT id,tenant_id,user_id,expected_phone,pending_identity FROM invitations
        WHERE token_hash=$1 AND expires_at>now() AND redeemed_at IS NULL FOR UPDATE",
    )
    .bind(digest(code))
    .fetch_optional(&mut *tx)
    .await?;
    let Some((id, tenant, user, expected, pending)) = candidate else {
        return invalid_invite(app, tx, identity).await;
    };
    if let Some(number) = &message.phone {
        if number != &expected {
            return invalid_invite(app, tx, identity).await;
        }
        let membership = store::activate(tx, id, tenant, identity, &user).await?;
        if membership.is_none() {
            return invalid_invite(app, tx, identity).await;
        }
        return say(
            app,
            tx,
            identity,
            None,
            Outgoing::text(
                "Workspace linked. Send a command or use /switch to see your workspaces.",
            ),
        )
        .await;
    }
    if pending.is_some() {
        return say(
            app,
            tx,
            identity,
            None,
            Outgoing::text(
                "This invitation already has a pending pairing. Ask your administrator for help.",
            ),
        )
        .await;
    }
    let pairing = store::pairing_code();
    sqlx::query("UPDATE invitations SET pending_identity=$2,pairing_hash=$3 WHERE id=$1")
        .bind(id)
        .bind(identity)
        .bind(digest(&pairing))
        .execute(&mut *tx)
        .await?;
    say(app, tx, identity, None, Outgoing::text(format!(
        "Pairing code: {pairing}. Give it to your administrator through your usual trusted channel before the invitation expires."
    ))).await
}

async fn select_workspace(
    app: &App,
    tx: &mut PgConnection,
    identity: Uuid,
    session: Session,
    choice: &str,
) -> anyhow::Result<Routed> {
    let memberships = store::memberships(tx, identity).await?;
    if let Some(page) = choice
        .strip_prefix("page:")
        .and_then(|value| value.parse().ok())
    {
        return menu(
            app,
            tx,
            identity,
            session.conversation_id,
            &memberships,
            page,
        )
        .await;
    }
    let Some(id) = choice
        .strip_prefix("workspace:")
        .and_then(|value| value.parse::<Uuid>().ok())
    else {
        return stale(app, tx, identity).await;
    };
    let Some(membership) = memberships.iter().find(|m| m.id == id) else {
        return stale(app, tx, identity).await;
    };
    store::session(tx, identity, Some(id)).await?;
    say(
        app,
        tx,
        identity,
        None,
        Outgoing::text(format!(
            "Active workspace: {} ({})",
            membership.name, membership.slug
        )),
    )
    .await
}

async fn menu(
    app: &App,
    tx: &mut PgConnection,
    identity: Uuid,
    conversation: Uuid,
    items: &[Membership],
    page: usize,
) -> anyhow::Result<Routed> {
    if items.is_empty() {
        return no_session(app, tx, identity).await;
    }
    let pages = items.len().div_ceil(9);
    let page = page.clamp(1, pages);
    let start = (page - 1) * 9;
    let visible = items.iter().enumerate().skip(start).take(9);
    let mut text = format!("Choose a workspace ({page}/{pages}).");
    let mut rows = Vec::new();
    for (index, m) in visible {
        let label = format!("{}. {}", index + 1, m.name);
        text.push_str(&format!("\n{label} ({})", m.slug));
        rows.push(Choice {
            id: format!("workspace:{}", m.id),
            title: label.chars().take(24).collect(),
        });
    }
    if pages > 1 {
        rows.push(Choice {
            id: format!("page:{}", if page < pages { page + 1 } else { 1 }),
            title: "More workspaces".into(),
        });
    }
    say(
        app,
        tx,
        identity,
        Some(conversation),
        Outgoing::List {
            text,
            button: "Workspaces".into(),
            rows,
        },
    )
    .await
}

async fn stale(app: &App, tx: &mut PgConnection, identity: Uuid) -> anyhow::Result<Routed> {
    say(
        app,
        tx,
        identity,
        None,
        Outgoing::text("This selection is no longer active. Request a new menu or use /switch."),
    )
    .await
}

async fn no_session(app: &App, tx: &mut PgConnection, identity: Uuid) -> anyhow::Result<Routed> {
    say(app, tx, identity, None, Outgoing::text(no_session_text())).await
}

async fn invalid_invite(
    app: &App,
    tx: &mut PgConnection,
    identity: Uuid,
) -> anyhow::Result<Routed> {
    say(
        app,
        tx,
        identity,
        None,
        Outgoing::text(
            "This invitation cannot be used. Ask your administrator for a new invitation.",
        ),
    )
    .await
}

async fn say(
    app: &App,
    tx: &mut PgConnection,
    identity: Uuid,
    conversation: Option<Uuid>,
    body: Outgoing,
) -> anyhow::Result<Routed> {
    anyhow::ensure!(body.validate().is_ok(), "invalid bridge reply");
    store::create_message(
        tx,
        NewMessage {
            channel: &app.channel,
            identity,
            app: None,
            conversation,
            key: None,
            body,
        },
    )
    .await?;
    Ok(Routed::Reply)
}
