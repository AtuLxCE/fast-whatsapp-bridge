use super::{
    Payload, help_text, is_control, no_session_text, supported_types_text, window_timestamp,
};
use crate::App;
use bridge_core::{Incoming, MessageEvent, Outgoing};
use bridge_store::Job;
use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::PgConnection;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub fn compatible(payload: &Payload) -> bool {
    match &payload.message.message {
        Incoming::Text { text } => !is_control(text.trim()),
        Incoming::Unsupported => true,
        Incoming::Selection { .. } => false,
    }
}

#[derive(sqlx::FromRow)]
struct SessionSnapshot {
    identity_id: Uuid,
    conversation_id: Option<Uuid>,
    app_id: Option<Uuid>,
    tenant_id: Option<Uuid>,
    user_id: Option<String>,
}

pub struct Finished {
    pub accepted: Vec<DateTime<Utc>>,
    pub replies: bool,
    pub callbacks: bool,
}

// The caller locks distinct queue heads and stops the batch before the first
// command that mutates a session. Writes to a session take its identity lock.
pub async fn route(
    app: &App,
    tx: &mut PgConnection,
    jobs: Vec<(&Job, Payload)>,
) -> anyhow::Result<Finished> {
    let now = Utc::now();
    let mut pending = Vec::with_capacity(jobs.len());
    let mut ids = Vec::with_capacity(jobs.len());
    let mut at = Vec::with_capacity(jobs.len());
    let mut clamped = Vec::with_capacity(jobs.len());
    let mut completed = Vec::with_capacity(jobs.len());
    let mut accepted = Vec::with_capacity(jobs.len());

    for (job, payload) in jobs {
        if let Some(stamp) = window_timestamp(now, payload.message.at) {
            ids.push(payload.identity);
            at.push(payload.message.at);
            clamped.push(stamp);
            pending.push((job, payload));
        } else {
            completed.push(job.id);
            accepted.push(job.accepted_at);
        }
    }

    let locked: HashSet<Uuid> = if ids.is_empty() {
        HashSet::new()
    } else {
        sqlx::query_scalar(
            "SELECT id FROM identities WHERE id=ANY($1) ORDER BY id FOR UPDATE SKIP LOCKED",
        )
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .collect()
    };
    let snapshots: Vec<SessionSnapshot> = if locked.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as(
            "WITH applied AS (
            UPDATE identities AS i SET last_inbound=GREATEST(i.last_inbound,input.clamped)
            FROM unnest($1::uuid[],$2::timestamptz[],$3::timestamptz[]) AS input(id,at,clamped)
            WHERE i.id=input.id AND i.id=ANY($4) AND NOT EXISTS (
                SELECT 1 FROM sessions s WHERE s.identity_id=i.id AND s.activated_at>input.at
            ) RETURNING i.id
        )
        SELECT a.id AS identity_id,s.conversation_id,t.app_id,t.id AS tenant_id,m.user_id
        FROM applied a LEFT JOIN sessions s ON s.identity_id=a.id
        LEFT JOIN memberships m ON m.id=s.membership_id AND m.identity_id=a.id AND m.active
        LEFT JOIN tenants t ON t.id=m.tenant_id",
        )
        .bind(&ids)
        .bind(&at)
        .bind(&clamped)
        .bind(locked.iter().copied().collect::<Vec<_>>())
        .fetch_all(&mut *tx)
        .await?
    };
    let mut snapshots: HashMap<_, _> = snapshots
        .into_iter()
        .map(|snapshot| (snapshot.identity_id, snapshot))
        .collect();
    let mut replies = Vec::new();
    let mut callbacks = Vec::new();

    for (job, payload) in pending {
        if !locked.contains(&payload.identity) {
            continue;
        }
        // A locked identity missing from the update was stale, so finish it
        // without touching its current session or delivering an event.
        completed.push(job.id);
        accepted.push(job.accepted_at);
        let Some(snapshot) = snapshots.remove(&payload.identity) else {
            continue;
        };
        let reply = match payload.message.message {
            Incoming::Text { ref text } if matches!(text.trim(), "/help" | "/start") => {
                help_text(app)
            }
            Incoming::Unsupported => supported_types_text().into(),
            incoming @ Incoming::Text { .. } => {
                if let (Some(app_id), Some(tenant_id), Some(user_id), Some(conversation_id)) = (
                    snapshot.app_id,
                    snapshot.tenant_id,
                    snapshot.user_id,
                    snapshot.conversation_id,
                ) {
                    let event = MessageEvent {
                        version: "1",
                        event: "message.received",
                        event_id: Uuid::new_v4(),
                        tenant_id,
                        user_id,
                        conversation_id,
                        received_at: payload.message.at,
                        message: incoming,
                    };
                    callbacks.push(json!({"app_id":app_id,"lane":conversation_id,"payload":event}));
                    continue;
                }
                no_session_text().into()
            }
            Incoming::Selection { .. } => unreachable!("selections use the individual worker"),
        };
        let body = Outgoing::text(reply);
        anyhow::ensure!(body.validate().is_ok(), "invalid bridge reply");
        replies.push(json!({"id":Uuid::new_v4(),"identity":payload.identity,"body":body}));
    }

    if !completed.is_empty() {
        // Producers lock lane heads in this order when they append work.
        sqlx::query(
            "SELECT lane FROM inbound_lane_heads WHERE job_id=ANY($1) ORDER BY lane FOR UPDATE",
        )
        .bind(&completed)
        .execute(&mut *tx)
        .await?;
        sqlx::query("WITH replies AS MATERIALIZED (
            SELECT * FROM jsonb_to_recordset($2) AS reply(id uuid, identity uuid, body jsonb)
        ), saved AS (
            INSERT INTO messages(id,channel,identity_id,body)
            SELECT id,$1,identity,body FROM replies
        ), outgoing AS (
            INSERT INTO jobs(kind,lane,app_id,payload)
            SELECT 'send',identity::text,NULL,jsonb_build_object('id',id,'wire',body) FROM replies
            UNION ALL
            SELECT 'callback',lane,app_id,payload
            FROM jsonb_to_recordset($3) AS callback(lane text,app_id uuid,payload jsonb)
        )
        UPDATE jobs SET state='done',lease_until=NULL,completed_at=now(),last_error=NULL,payload='{}'::jsonb
        WHERE id=ANY($4)")
            .bind(&app.channel).bind(sqlx::types::Json(&replies)).bind(sqlx::types::Json(&callbacks))
            .bind(&completed).execute(&mut *tx).await?;
    }
    Ok(Finished {
        accepted,
        replies: !replies.is_empty(),
        callbacks: !callbacks.is_empty(),
    })
}
