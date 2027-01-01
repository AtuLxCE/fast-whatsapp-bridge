use crate::{App, routing};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequestParts, Path, Query, State},
    http::{HeaderMap, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use bridge_core::{Outgoing, digest, fits, phone, token, verify};
use bridge_store::{self as store, NewMessage};
use bridge_whatsapp::Event;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashSet, time::Instant};
use subtle::ConstantTimeEq;
use uuid::Uuid;

pub fn router(app: App) -> Router {
    let mut router = Router::new()
        .route("/webhooks/whatsapp", get(verify_hook).post(webhook))
        .route("/v1/tenants", post(tenant))
        .route("/v1/invitations", post(invitation))
        .route("/v1/invitations/{id}", get(invitation_status))
        .route("/v1/invitations/{id}/approve", post(approve))
        .route("/v1/memberships/{id}", delete(revoke))
        .route("/v1/messages", post(send))
        .route("/v1/messages/{id}", get(message))
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics));
    if app.simulator_key.is_some() {
        router = router.route("/simulator/messages", get(sim_messages).post(sim_inbound));
    }
    router
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(app)
}

pub struct ApiError(StatusCode, &'static str);
type Result<T> = std::result::Result<T, ApiError>;

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        tracing::warn!(db_code=?error.as_database_error().and_then(|e| e.code()), "database operation failed");
        Self(StatusCode::SERVICE_UNAVAILABLE, "database unavailable")
    }
}

fn invalid(reason: &'static str) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, reason)
}
fn missing() -> ApiError {
    ApiError(StatusCode::NOT_FOUND, "resource not found")
}
fn unauthorized() -> ApiError {
    ApiError(StatusCode::UNAUTHORIZED, "unauthorized")
}
fn conflict(reason: &'static str) -> ApiError {
    ApiError(StatusCode::CONFLICT, reason)
}

struct Key(Uuid);

fn bearer(headers: &HeaderMap) -> Result<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .filter(|s| (24..=512).contains(&s.len()))
        .ok_or_else(unauthorized)
}

impl FromRequestParts<App> for Key {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, app: &App) -> Result<Self> {
        let id = store::authenticate(&app.db, bearer(&parts.headers)?)
            .await?
            .ok_or_else(unauthorized)?;
        if !store::rate_limit(&app.db, id, app.rate_limit).await? {
            return Err(ApiError(
                StatusCode::TOO_MANY_REQUESTS,
                "application rate limit exceeded",
            ));
        }
        Ok(Key(id))
    }
}

#[derive(Deserialize)]
struct Challenge {
    #[serde(rename = "hub.mode")]
    mode: String,
    #[serde(rename = "hub.verify_token")]
    token: String,
    #[serde(rename = "hub.challenge")]
    challenge: String,
}

async fn verify_hook(State(app): State<App>, Query(q): Query<Challenge>) -> Result<String> {
    if q.mode == "subscribe" && bool::from(digest(&q.token).ct_eq(&digest(&app.verify_token))) {
        Ok(q.challenge)
    } else {
        Err(unauthorized())
    }
}

async fn webhook(State(app): State<App>, headers: HeaderMap, body: Bytes) -> Result<StatusCode> {
    let start = Instant::now();
    let signature = headers
        .get("x-hub-signature-256")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("sha256="))
        .ok_or_else(unauthorized)?;
    if !verify(&app.webhook_secret, &[&body], signature) {
        return Err(unauthorized());
    }
    ingest(&app, &body).await?;
    app.metrics.ack.observe(start.elapsed());
    Ok(StatusCode::OK)
}

async fn ingest(app: &App, body: &[u8]) -> Result<()> {
    let events =
        bridge_whatsapp::decode(body, &app.channel).map_err(|_| invalid("invalid webhook"))?;
    if events.is_empty() {
        return Ok(());
    }
    // A committed append is the acknowledgment boundary. The worker promotes
    // signed, normalized events into the per-sender queues after this request.
    sqlx::query("INSERT INTO webhook_inbox(channel,events) VALUES($1,$2)")
        .bind(&app.channel)
        .bind(sqlx::types::Json(events))
        .execute(&app.ingress_db)
        .await?;
    app.wake.ingress.notify_one();
    Ok(())
}

#[derive(sqlx::FromRow)]
struct AcceptedBatch {
    id: i64,
    accepted_at: chrono::DateTime<Utc>,
    events: sqlx::types::Json<Vec<Event>>,
}

pub async fn promote_webhooks(app: &App) -> anyhow::Result<bool> {
    let mut tx = app.db.begin().await?;
    let owns_channel: bool = sqlx::query_scalar(
        "SELECT pg_try_advisory_xact_lock(hashtextextended('webhook-inbox:' || $1,0))",
    )
    .bind(&app.channel)
    .fetch_one(&mut *tx)
    .await?;
    if !owns_channel {
        return Ok(false);
    }
    let batches: Vec<AcceptedBatch> = sqlx::query_as(
        "SELECT id,accepted_at,events FROM webhook_inbox
        WHERE channel=$1 ORDER BY id LIMIT 16",
    )
    .bind(&app.channel)
    .fetch_all(&mut *tx)
    .await?;
    if batches.is_empty() {
        return Ok(false);
    }

    let mut ids = Vec::with_capacity(batches.len());
    let mut events = Vec::new();
    for batch in batches {
        ids.push(batch.id);
        events.extend(
            batch
                .events
                .0
                .into_iter()
                .map(|event| (event, batch.accepted_at)),
        );
    }
    let mut inbound = 0;
    let mut statuses = 0;
    let entries: Vec<_> = events
        .iter()
        .map(|(event, accepted_at)| match event {
            Event::Message(m) => {
                inbound += 1;
                json!({"kind":"inbound", "phone":m.phone, "bsuid":m.bsuid,
                "dedupe":format!("in:{}:{}",app.channel,m.provider_id), "payload":m,
                "accepted_at":accepted_at})
            }
            Event::Status(s) => {
                statuses += 1;
                let lane = format!("{}:{}", app.channel, s.provider_id);
                json!({"kind":"status", "lane":lane, "dedupe":format!("status:{lane}:{}",s.status),
                "payload":s,"accepted_at":accepted_at})
            }
        })
        .collect();
    let persisted: bool = sqlx::query_scalar("SELECT enqueue_known_webhook($1,$2)")
        .bind(&app.channel)
        .bind(sqlx::types::Json(entries))
        .fetch_one(&mut *tx)
        .await?;
    if !persisted {
        persist_with_identity_resolution(&mut tx, &app.channel, events).await?;
    }
    sqlx::query("DELETE FROM webhook_inbox WHERE id=ANY($1)")
        .bind(ids)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    if inbound > 1 {
        app.wake.inbound.notify_waiters();
    } else if inbound == 1 {
        app.wake.inbound.notify_one();
    }
    if statuses > 0 {
        app.wake.status.notify_one();
    }
    Ok(true)
}

async fn persist_with_identity_resolution(
    tx: &mut sqlx::PgConnection,
    channel: &str,
    events: Vec<(Event, chrono::DateTime<Utc>)>,
) -> anyhow::Result<()> {
    let keys = events
        .iter()
        .flat_map(|event| match &event.0 {
            Event::Message(m) => {
                store::identity_keys(channel, m.phone.as_deref(), m.bsuid.as_deref())
            }
            Event::Status(_) => Vec::new(),
        })
        .collect();
    store::lock_identities(tx, keys).await?;
    let message_keys: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.0 {
            Event::Message(message) => Some(format!("in:{}:{}", channel, message.provider_id)),
            Event::Status(_) => None,
        })
        .collect();
    let mut seen: HashSet<String> = if message_keys.is_empty() {
        HashSet::new()
    } else {
        sqlx::query_scalar("SELECT dedupe FROM jobs WHERE dedupe = ANY($1)")
            .bind(&message_keys)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .collect()
    };
    let mut jobs = Vec::with_capacity(events.len());
    for (event, accepted_at) in events {
        match event {
            Event::Message(m) => {
                let dedupe = format!("in:{}:{}", channel, m.provider_id);
                if !seen.insert(dedupe.clone()) {
                    continue;
                }
                let identity = store::resolve_identity(
                    &mut *tx,
                    channel,
                    m.phone.as_deref(),
                    m.bsuid.as_deref(),
                )
                .await?;
                jobs.push(json!({"kind":"inbound","lane":identity,"dedupe":dedupe,
                    "payload":{"identity":identity,"message":m},"accepted_at":accepted_at}));
            }
            Event::Status(s) => {
                let lane = format!("{}:{}", channel, s.provider_id);
                let dedupe = format!("status:{lane}:{}", s.status);
                jobs.push(json!({"kind":"status","lane":lane,"dedupe":dedupe,"payload":s,"accepted_at":accepted_at}));
            }
        }
    }
    if !jobs.is_empty() {
        sqlx::query(
            "INSERT INTO jobs(kind,lane,dedupe,payload,accepted_at)
            SELECT value->>'kind',value->>'lane',value->>'dedupe',value->'payload',(value->>'accepted_at')::timestamptz
            FROM jsonb_array_elements($1) WITH ORDINALITY AS batch(value, position)
            ORDER BY position ON CONFLICT(dedupe) DO NOTHING",
        )
        .bind(sqlx::types::Json(jobs))
        .execute(&mut *tx)
        .await?;
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tenant {
    external_id: String,
    name: String,
}

async fn tenant(
    State(app): State<App>,
    Key(key): Key,
    Json(body): Json<Tenant>,
) -> Result<impl IntoResponse> {
    if !fits(&body.external_id, 100) || !fits(&body.name, 60) {
        return Err(invalid("invalid tenant"));
    }
    let id: Uuid = sqlx::query_scalar(
        "INSERT INTO tenants(id,app_id,external_id,name) VALUES($1,$2,$3,$4)
        ON CONFLICT(app_id,external_id) DO UPDATE SET name=EXCLUDED.name RETURNING id",
    )
    .bind(Uuid::new_v4())
    .bind(key)
    .bind(body.external_id)
    .bind(body.name)
    .fetch_one(&app.db)
    .await?;
    Ok(Json(json!({"tenant_id":id})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Invite {
    tenant_id: Uuid,
    user_id: String,
    phone: String,
}

async fn invitation(
    State(app): State<App>,
    Key(key): Key,
    Json(body): Json<Invite>,
) -> Result<impl IntoResponse> {
    let expected =
        phone(&body.phone).ok_or_else(|| invalid("invalid international phone number"))?;
    if !fits(&body.user_id, 128) {
        return Err(invalid("invalid user_id"));
    }
    let id = Uuid::new_v4();
    let code = token();
    let expires_at: chrono::DateTime<Utc> = sqlx::query_scalar(
        "INSERT INTO invitations(id,tenant_id,user_id,expected_phone,token_hash,expires_at)
        SELECT $1,id,$3,$4,$5,now()+interval '15 minutes' FROM tenants WHERE id=$2 AND app_id=$6 RETURNING expires_at")
        .bind(id).bind(body.tenant_id).bind(body.user_id).bind(expected).bind(digest(&code)).bind(key)
        .fetch_optional(&app.db).await?.ok_or_else(missing)?;
    let url = format!("https://wa.me/{}?text=%2Fjoin%20{code}", app.bot_phone);
    Ok((
        StatusCode::CREATED,
        Json(json!({"invitation_id":id,"url":url,"expires_at":expires_at})),
    ))
}

async fn invitation_status(
    State(app): State<App>,
    Key(app_id): Key,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    let (status, membership): (String, Option<Uuid>) = sqlx::query_as(
        "SELECT CASE WHEN i.membership_id IS NOT NULL AND m.active THEN 'redeemed'
                WHEN i.redeemed_at IS NOT NULL THEN 'revoked'
                WHEN i.expires_at<=now() THEN 'expired'
                WHEN i.pending_identity IS NOT NULL THEN 'pending' ELSE 'new' END AS status,
                i.membership_id FROM invitations i JOIN tenants t ON t.id=i.tenant_id
                LEFT JOIN memberships m ON m.id=i.membership_id WHERE i.id=$1 AND t.app_id=$2",
    )
    .bind(id)
    .bind(app_id)
    .fetch_optional(&app.db)
    .await?
    .ok_or_else(missing)?;
    Ok(Json(if let Some(id) = membership {
        json!({"status":status,"membership_id":id})
    } else {
        json!({"status":status})
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    pairing_code: String,
}

async fn approve(
    State(app): State<App>,
    Key(key): Key,
    Path(id): Path<Uuid>,
    Json(body): Json<Approval>,
) -> Result<impl IntoResponse> {
    if body.pairing_code.len() != 12 {
        return Err(invalid("invalid pairing code"));
    }
    let mut tx = app.db.begin().await?;
    let identity: Uuid = sqlx::query_scalar(
        "SELECT i.pending_identity FROM invitations i JOIN tenants t ON t.id=i.tenant_id
        WHERE i.id=$1 AND t.app_id=$2 AND i.pending_identity IS NOT NULL",
    )
    .bind(id)
    .bind(key)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(missing)?;
    routing::lock_identity(&mut tx, identity).await?;
    let (tenant, user, code): (Uuid, String, Vec<u8>) = sqlx::query_as(
        "SELECT i.tenant_id,i.user_id,i.pairing_hash FROM invitations i JOIN tenants t ON t.id=i.tenant_id
        WHERE i.id=$1 AND t.app_id=$2 AND i.pending_identity=$3 AND i.pairing_hash IS NOT NULL
        AND i.redeemed_at IS NULL AND i.expires_at>now() FOR UPDATE OF i")
        .bind(id).bind(key).bind(identity).fetch_optional(&mut *tx).await?.ok_or_else(missing)?;
    if !bool::from(code.ct_eq(&digest(&body.pairing_code))) {
        return Err(missing());
    }
    let membership = store::activate(&mut tx, id, tenant, identity, &user)
        .await?
        .ok_or_else(|| conflict("user is already linked to another WhatsApp identity"))?;
    sqlx::query(
        "UPDATE sessions SET activated_at=GREATEST(activated_at,date_trunc('second',now()))
        WHERE identity_id=$1",
    )
    .bind(identity)
    .execute(&mut *tx)
    .await?;
    store::create_message(
        &mut tx,
        NewMessage {
            channel: &app.channel,
            identity,
            app: None,
            conversation: None,
            key: None,
            body: Outgoing::text(
                "Workspace linked. Send a command or use /switch to see your workspaces.",
            ),
        },
    )
    .await?;
    tx.commit().await?;
    app.wake.send.notify_one();
    Ok(Json(json!({"membership_id":membership})))
}

async fn revoke(State(app): State<App>, Key(key): Key, Path(id): Path<Uuid>) -> Result<StatusCode> {
    let mut tx = app.db.begin().await?;
    let row: Option<(Uuid, Uuid, String)> = sqlx::query_as(
        "SELECT m.identity_id,m.tenant_id,m.user_id FROM memberships m JOIN tenants t ON t.id=m.tenant_id
         WHERE m.id=$1 AND t.app_id=$2").bind(id).bind(key).fetch_optional(&mut *tx).await?;
    let (identity, tenant, user) = row.ok_or_else(missing)?;
    routing::lock_identity(&mut tx, identity).await?;
    sqlx::query("UPDATE memberships SET active=false WHERE id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE invitations SET redeemed_at=now(),pairing_hash=NULL
        WHERE tenant_id=$1 AND user_id=$2 AND redeemed_at IS NULL",
    )
    .bind(tenant)
    .bind(user)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct Send {
    conversation_id: Uuid,
    #[serde(flatten)]
    body: Outgoing,
}

async fn send(
    State(app): State<App>,
    Key(key): Key,
    headers: HeaderMap,
    Json(send): Json<Send>,
) -> Result<impl IntoResponse> {
    let idempotency = headers
        .get("idempotency-key")
        .and_then(|h| h.to_str().ok())
        .filter(|s| fits(s, 128))
        .ok_or_else(|| invalid("valid Idempotency-Key required"))?;
    send.body.validate().map_err(invalid)?;
    let mut tx = app.db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 1))")
        .bind(format!("{key}:{idempotency}"))
        .execute(&mut *tx)
        .await?;
    let prior: Option<(Uuid, Uuid, sqlx::types::Json<Outgoing>, String)> = sqlx::query_as(
        "SELECT id,conversation_id,body,status FROM messages WHERE app_id=$1 AND idempotency_key=$2")
        .bind(key).bind(idempotency).fetch_optional(&mut *tx).await?;
    if let Some((id, conversation, body, status)) = prior {
        if conversation != send.conversation_id || body.0 != send.body {
            return Err(conflict("idempotency key already used for another request"));
        }
        return Ok((StatusCode::OK, Json(json!({"id":id,"status":status}))));
    }
    let (identity, channel, last): (Uuid, String, chrono::DateTime<Utc>) = sqlx::query_as(
        "SELECT i.id,i.channel,i.last_inbound FROM sessions s JOIN memberships m ON m.id=s.membership_id
        JOIN tenants t ON t.id=m.tenant_id JOIN identities i ON i.id=s.identity_id
        WHERE s.conversation_id=$1 AND t.app_id=$2 AND m.active FOR UPDATE OF i")
        .bind(send.conversation_id).bind(key).fetch_optional(&mut *tx).await?.ok_or_else(missing)?;
    if last + chrono::Duration::hours(24) <= Utc::now() {
        return Err(conflict("customer service window is closed"));
    }
    let id = store::create_message(
        &mut tx,
        NewMessage {
            channel: &channel,
            identity,
            app: Some(key),
            conversation: Some(send.conversation_id),
            key: Some(idempotency),
            body: send.body,
        },
    )
    .await?;
    tx.commit().await?;
    app.wake.send.notify_one();
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"id":id,"status":"queued"})),
    ))
}

async fn message(
    State(app): State<App>,
    Key(key): Key,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    let status: String =
        sqlx::query_scalar("SELECT status FROM messages WHERE app_id=$1 AND id=$2")
            .bind(key)
            .bind(id)
            .fetch_optional(&app.db)
            .await?
            .ok_or_else(missing)?;
    Ok(Json(json!({"id":id,"status":status})))
}

async fn ready(State(app): State<App>) -> Result<StatusCode> {
    sqlx::query("SELECT 1").execute(&app.db).await?;
    Ok(StatusCode::OK)
}

async fn metrics(State(app): State<App>) -> Result<impl IntoResponse> {
    let counts: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT kind,state,count(*) FROM jobs WHERE state IN ('pending','dead') GROUP BY kind,state
         UNION ALL SELECT 'ingress','pending',count(*) FROM webhook_inbox WHERE channel=$1",
    )
    .bind(&app.channel)
    .fetch_all(&app.db)
    .await?;
    let mut body = app.metrics.ack.render("bridge_webhook_ack_seconds");
    body.push_str(&app.metrics.routing.render("bridge_routing_seconds"));
    body.push_str("# TYPE bridge_queue_jobs gauge\n");
    for (kind, state, count) in counts {
        body.push_str(&format!(
            "bridge_queue_jobs{{kind=\"{kind}\",state=\"{state}\"}} {count}\n"
        ));
    }
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body))
}

fn sim_auth(app: &App, headers: &HeaderMap) -> Result<()> {
    let expected = app.simulator_key.as_ref().ok_or_else(missing)?;
    if bool::from(digest(bearer(headers)?).ct_eq(&digest(expected))) {
        Ok(())
    } else {
        Err(unauthorized())
    }
}

async fn sim_inbound(
    State(app): State<App>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode> {
    sim_auth(&app, &headers)?;
    ingest(&app, &body).await?;
    Ok(StatusCode::OK)
}

#[derive(Deserialize)]
struct SimQuery {
    phone: Option<String>,
    bsuid: Option<String>,
}

async fn sim_messages(
    State(app): State<App>,
    headers: HeaderMap,
    Query(q): Query<SimQuery>,
) -> Result<Json<Value>> {
    sim_auth(&app, &headers)?;
    if q.phone.is_none() && q.bsuid.is_none() {
        return Err(invalid("phone or bsuid required"));
    }
    let rows: Vec<Value> = sqlx::query_scalar(
        "SELECT jsonb_build_object('id',m.id,'provider_id',m.provider_id,
        'body',m.body,'status',m.status,'wire',m.simulator_wire)
        FROM messages m JOIN identities i ON i.id=m.identity_id
        WHERE i.channel=$1 AND (i.phone=$2 OR i.bsuid=$3) AND m.status IN('sent','delivered','read')
        ORDER BY m.created_at DESC,m.id DESC LIMIT 30",
    )
    .bind(&app.channel)
    .bind(q.phone.as_deref().and_then(phone))
    .bind(q.bsuid)
    .fetch_all(&app.db)
    .await?;
    Ok(Json(json!(rows)))
}
