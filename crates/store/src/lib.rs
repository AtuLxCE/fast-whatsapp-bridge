use bridge_core::{Outgoing, digest, token};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

pub type Db = PgPool;
pub use sqlx::Error;

pub async fn connect(url: &str, max: u32) -> anyhow::Result<Db> {
    Ok(PgPoolOptions::new()
        .max_connections(max)
        .connect(url)
        .await?)
}

pub async fn migrate(db: &Db) -> anyhow::Result<()> {
    sqlx::migrate!().run(db).await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
pub struct Application {
    pub id: Uuid,
    pub callback_url: String,
    pub callback_secret: String,
}

pub async fn provision(
    db: &Db,
    slug: &str,
    url: &str,
    api_key: &str,
    callback_secret: &str,
    ensure: bool,
) -> Result<Uuid, Error> {
    if ensure {
        return sqlx::query_scalar("INSERT INTO applications (id,slug,callback_url,callback_secret,api_key_hash)
            VALUES ($1,$2,$3,$4,$5) ON CONFLICT(slug) DO UPDATE SET slug=EXCLUDED.slug
            WHERE applications.callback_url=$3 AND applications.callback_secret=$4 AND applications.api_key_hash=$5
            RETURNING id")
            .bind(Uuid::new_v4()).bind(slug).bind(url).bind(callback_secret).bind(digest(api_key))
            .fetch_one(db).await;
    }
    sqlx::query_scalar(
        "INSERT INTO applications (id, slug, callback_url, callback_secret, api_key_hash)
        VALUES ($1,$2,$3,$4,$5) RETURNING id",
    )
    .bind(Uuid::new_v4())
    .bind(slug)
    .bind(url)
    .bind(callback_secret)
    .bind(digest(api_key))
    .fetch_one(db)
    .await
}

pub async fn authenticate(db: &Db, key: &str) -> Result<Option<Uuid>, Error> {
    sqlx::query_scalar("SELECT id FROM applications WHERE api_key_hash = $1")
        .bind(digest(key))
        .fetch_optional(db)
        .await
}

pub async fn application(db: &Db, id: Uuid) -> Result<Application, Error> {
    sqlx::query_as("SELECT id, callback_url, callback_secret FROM applications WHERE id=$1")
        .bind(id)
        .fetch_one(db)
        .await
}

pub async fn rate_limit(db: &Db, app: Uuid, maximum: i32) -> Result<bool, Error> {
    Ok(sqlx::query_scalar::<_, i32>(
        "INSERT INTO rate_limits (app_id,bucket)
        VALUES ($1, floor(extract(epoch FROM now()) / 60)::bigint)
        ON CONFLICT (app_id,bucket) DO UPDATE SET requests=rate_limits.requests+1
        WHERE rate_limits.requests < $2 RETURNING requests",
    )
    .bind(app)
    .bind(maximum)
    .fetch_optional(db)
    .await?
    .is_some())
}

pub fn identity_keys(channel: &str, phone: Option<&str>, bsuid: Option<&str>) -> Vec<String> {
    let mut keys = Vec::with_capacity(2);
    if let Some(phone) = phone {
        keys.push(format!("{channel}:phone:{phone}"));
    }
    if let Some(bsuid) = bsuid {
        keys.push(format!("{channel}:bsuid:{bsuid}"));
    }
    keys
}

pub async fn lock_identities(tx: &mut PgConnection, keys: Vec<String>) -> Result<(), Error> {
    if keys.is_empty() {
        return Ok(());
    }
    sqlx::query("SELECT pg_advisory_xact_lock(key) FROM
        (SELECT DISTINCT hashtextextended(input, 0) AS key FROM unnest($1::text[]) input ORDER BY key) sorted")
        .bind(keys).execute(tx).await?;
    Ok(())
}

pub async fn resolve_identity(
    tx: &mut PgConnection,
    channel: &str,
    phone: Option<&str>,
    bsuid: Option<&str>,
) -> Result<Uuid, Error> {
    let matches: Vec<(Uuid, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT id, phone, bsuid FROM identities WHERE channel=$1 AND (phone=$2 OR bsuid=$3)",
    )
    .bind(channel)
    .bind(phone)
    .bind(bsuid)
    .fetch_all(&mut *tx)
    .await?;
    if let Some((id, _, _)) = matches
        .iter()
        .find(|row| bsuid.is_some() && row.2.as_deref() == bsuid)
    {
        return Ok(*id);
    }
    if let Some((id, _, old_bsuid)) = matches.iter().find(|row| row.1.as_deref() == phone) {
        if bsuid.is_none() || old_bsuid.is_none() {
            if bsuid.is_some() {
                sqlx::query("UPDATE identities SET bsuid=$2 WHERE id=$1")
                    .bind(id)
                    .bind(bsuid)
                    .execute(tx)
                    .await?;
            }
            return Ok(*id);
        }
        // Meta reports a different BSUID for a known number. Do not transfer memberships.
        sqlx::query("UPDATE identities SET phone=NULL WHERE id=$1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    let id = Uuid::new_v4();
    sqlx::query("INSERT INTO identities (id, channel, phone, bsuid) VALUES ($1,$2,$3,$4)")
        .bind(id)
        .bind(channel)
        .bind(phone)
        .bind(bsuid)
        .execute(tx)
        .await?;
    Ok(id)
}

#[derive(sqlx::FromRow, Clone)]
pub struct Job {
    pub id: i64,
    pub app_id: Option<Uuid>,
    pub payload: Value,
    pub attempts: i32,
    pub accepted_at: DateTime<Utc>,
}

pub async fn enqueue(
    tx: &mut PgConnection,
    kind: &str,
    lane: &str,
    app: Option<Uuid>,
    dedupe: Option<&str>,
    payload: Value,
) -> Result<(), Error> {
    sqlx::query(
        "INSERT INTO jobs (kind,lane,app_id,dedupe,payload) VALUES ($1,$2,$3,$4,$5)
        ON CONFLICT(dedupe) DO NOTHING",
    )
    .bind(kind)
    .bind(lane)
    .bind(app)
    .bind(dedupe)
    .bind(payload)
    .execute(tx)
    .await?;
    Ok(())
}

/// Inbound processing consists entirely of PostgreSQL work. Claim the oldest
/// ready job per lane with a row lock held through the routing transaction.
pub async fn lock_inbound(tx: &mut PgConnection) -> Result<Option<Job>, Error> {
    sqlx::query_as(
        "SELECT j.id,j.app_id,j.payload,j.attempts,j.accepted_at
        FROM inbound_lane_heads h JOIN jobs j ON j.id=h.job_id
        WHERE h.ready_at<=now() AND j.state='pending' AND j.ready_at<=now()
        AND (j.lease_until IS NULL OR j.lease_until<=now())
        ORDER BY h.ready_at,h.job_id LIMIT 1 FOR UPDATE OF j SKIP LOCKED",
    )
    .fetch_optional(tx)
    .await
}

pub async fn record_inbound_failure(tx: &mut PgConnection, job: &Job) -> Result<(), Error> {
    let mut job = job.clone();
    job.attempts =
        sqlx::query_scalar("UPDATE jobs SET attempts=attempts+1 WHERE id=$1 RETURNING attempts")
            .bind(job.id)
            .fetch_one(&mut *tx)
            .await?;
    retry(tx, &job, "internal processing failure", 8).await?;
    Ok(())
}

pub async fn claim(db: &Db, kind: &str) -> Result<Option<Job>, Error> {
    if kind != "callback" {
        return claim_on(db, kind).await;
    }
    // The callback scheduler lock is shared across replicas so one blocked
    // application can hold at most two worker slots.
    let mut tx = db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(4147432304)")
        .execute(&mut *tx)
        .await?;
    let job = claim_on(&mut *tx, kind).await?;
    tx.commit().await?;
    Ok(job)
}

async fn claim_on<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    kind: &str,
) -> Result<Option<Job>, Error> {
    sqlx::query_as("WITH candidate AS (
        SELECT j.id FROM jobs j
        WHERE j.kind=$1 AND j.state='pending' AND j.ready_at<=now()
        AND (j.lease_until IS NULL OR (j.kind<>'send' AND j.lease_until<=now()))
        AND NOT EXISTS (SELECT 1 FROM jobs p
            WHERE p.kind=j.kind AND p.lane=j.lane AND p.id<j.id AND p.state='pending')
        AND (j.kind<>'callback' OR (SELECT count(*) FROM jobs c
            WHERE c.kind='callback' AND c.app_id=j.app_id AND c.state='pending' AND c.lease_until>now())<2)
        ORDER BY j.ready_at, j.id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
    ) UPDATE jobs SET lease_until=now()+interval '30 seconds', attempts=attempts+1
      FROM candidate WHERE jobs.id=candidate.id
      RETURNING jobs.id,jobs.app_id,jobs.payload,jobs.attempts,jobs.accepted_at")
        .bind(kind).fetch_optional(executor).await
}

pub async fn owns(tx: &mut PgConnection, job: &Job) -> Result<bool, Error> {
    Ok(sqlx::query_scalar::<_, i64>(
        "SELECT id FROM jobs
        WHERE id=$1 AND attempts=$2 AND state='pending' AND lease_until>now() FOR UPDATE",
    )
    .bind(job.id)
    .bind(job.attempts)
    .fetch_optional(tx)
    .await?
    .is_some())
}

pub async fn finish(
    tx: &mut PgConnection,
    job: &Job,
    state: &str,
    error: Option<&str>,
) -> Result<(), Error> {
    sqlx::query(
        "UPDATE jobs SET state=$3,last_error=$4,lease_until=NULL,completed_at=now(),
        payload=CASE WHEN $3='done' THEN '{}'::jsonb ELSE payload END
        WHERE id=$1 AND attempts=$2 AND state='pending'",
    )
    .bind(job.id)
    .bind(job.attempts)
    .bind(state)
    .bind(error)
    .execute(tx)
    .await?;
    Ok(())
}

pub async fn retry(tx: &mut PgConnection, job: &Job, error: &str, max: i32) -> Result<bool, Error> {
    if job.attempts >= max {
        finish(tx, job, "dead", Some(error)).await?;
        return Ok(false);
    }
    let seconds = 2_i32.pow(job.attempts.clamp(1, 9) as u32);
    sqlx::query(
        "UPDATE jobs SET ready_at=now()+make_interval(secs=>$3::double precision),
        lease_until=NULL,last_error=$4 WHERE id=$1 AND attempts=$2 AND state='pending'",
    )
    .bind(job.id)
    .bind(job.attempts)
    .bind(seconds as f64)
    .bind(error)
    .execute(tx)
    .await?;
    Ok(true)
}

pub async fn expire_sends(db: &Db) -> Result<(), Error> {
    sqlx::query(
        "WITH expired AS (
        SELECT id FROM jobs WHERE kind='send' AND state='pending' AND lease_until<=now()
        LIMIT 100 FOR UPDATE SKIP LOCKED
    ), lost AS (
        UPDATE jobs j SET state='dead', last_error='send outcome unknown', completed_at=now()
        FROM expired WHERE j.id=expired.id RETURNING (j.payload->>'id')::uuid AS message_id
    ) UPDATE messages m SET status='unknown'
      FROM lost WHERE m.id=lost.message_id AND m.status='queued'",
    )
    .execute(db)
    .await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
pub struct Membership {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub user_id: String,
    pub app_id: Uuid,
    pub name: String,
    pub slug: String,
}

pub async fn memberships(tx: &mut PgConnection, identity: Uuid) -> Result<Vec<Membership>, Error> {
    sqlx::query_as(
        "SELECT m.id,m.tenant_id,m.user_id,t.app_id,t.name,a.slug
        FROM memberships m JOIN tenants t ON t.id=m.tenant_id JOIN applications a ON a.id=t.app_id
        WHERE m.identity_id=$1 AND m.active ORDER BY t.name,a.slug,m.id",
    )
    .bind(identity)
    .fetch_all(tx)
    .await
}

pub async fn session(
    tx: &mut PgConnection,
    identity: Uuid,
    membership: Option<Uuid>,
) -> Result<Uuid, Error> {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO sessions(identity_id,membership_id,conversation_id,activated_at)
        SELECT id,$2,$3,last_inbound FROM identities WHERE id=$1
        ON CONFLICT(identity_id) DO UPDATE SET membership_id=$2,conversation_id=$3,
        activated_at=EXCLUDED.activated_at",
    )
    .bind(identity)
    .bind(membership)
    .bind(id)
    .execute(tx)
    .await?;
    Ok(id)
}

pub async fn activate(
    tx: &mut PgConnection,
    invitation: Uuid,
    tenant: Uuid,
    identity: Uuid,
    user: &str,
) -> Result<Option<Uuid>, Error> {
    let mut membership: Option<Uuid> = sqlx::query_scalar(
        "INSERT INTO memberships (id,tenant_id,identity_id,user_id)
        VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING id",
    )
    .bind(Uuid::new_v4())
    .bind(tenant)
    .bind(identity)
    .bind(user)
    .fetch_optional(&mut *tx)
    .await?;
    if membership.is_none() {
        membership = sqlx::query_scalar(
            "UPDATE memberships SET active=true
            WHERE tenant_id=$1 AND identity_id=$2 AND user_id=$3 RETURNING id",
        )
        .bind(tenant)
        .bind(identity)
        .bind(user)
        .fetch_optional(&mut *tx)
        .await?;
    }
    if let Some(id) = membership {
        sqlx::query("UPDATE invitations SET redeemed_at=now(), pairing_hash=NULL, membership_id=$2 WHERE id=$1")
            .bind(invitation).bind(id).execute(&mut *tx).await?;
        session(tx, identity, Some(id)).await?;
    }
    Ok(membership)
}

#[derive(sqlx::FromRow)]
pub struct Session {
    pub membership_id: Option<Uuid>,
    pub conversation_id: Uuid,
}

pub async fn active_session(
    tx: &mut PgConnection,
    identity: Uuid,
) -> Result<Option<Session>, Error> {
    sqlx::query_as("SELECT membership_id, conversation_id FROM sessions WHERE identity_id=$1")
        .bind(identity)
        .fetch_optional(tx)
        .await
}

pub async fn authorized(db: &Db, app: Uuid, conversation: Uuid) -> Result<bool, Error> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sessions s JOIN memberships m ON m.id=s.membership_id
        JOIN tenants t ON t.id=m.tenant_id WHERE s.conversation_id=$1 AND t.app_id=$2 AND m.active)")
        .bind(conversation).bind(app).fetch_one(db).await
}

pub struct NewMessage<'a> {
    pub channel: &'a str,
    pub identity: Uuid,
    pub app: Option<Uuid>,
    pub conversation: Option<Uuid>,
    pub key: Option<&'a str>,
    pub body: Outgoing,
}

pub async fn create_message(tx: &mut PgConnection, message: NewMessage<'_>) -> Result<Uuid, Error> {
    let id = Uuid::new_v4();
    let mut wire = message.body.clone();
    let mut selections = Vec::new();
    if let Some(choices) = wire.choices_mut() {
        for choice in choices {
            let token = Uuid::new_v4();
            selections.push(json!({"token":token,"choice":choice.id}));
            choice.id = token.to_string();
        }
    }
    sqlx::query(
        "WITH message AS (
        INSERT INTO messages (id,channel,identity_id,app_id,conversation_id,idempotency_key,body)
        VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id
    ), choices AS (
        INSERT INTO selections(token,message_id,choice,expires_at)
        SELECT selection.token,message.id,selection.choice,now()+interval '15 minutes'
        FROM message CROSS JOIN jsonb_to_recordset($8) AS selection(token uuid, choice text)
    )
    INSERT INTO jobs (kind,lane,app_id,payload)
    SELECT 'send',$3::uuid::text,$4,$9 FROM message",
    )
    .bind(id)
    .bind(message.channel)
    .bind(message.identity)
    .bind(message.app)
    .bind(message.conversation)
    .bind(message.key)
    .bind(sqlx::types::Json(message.body))
    .bind(sqlx::types::Json(selections))
    .bind(json!({"id":id,"wire":wire}))
    .execute(tx)
    .await?;
    Ok(id)
}

pub async fn take_selection(
    tx: &mut PgConnection,
    identity: Uuid,
    conversation: Uuid,
    token: Uuid,
) -> Result<Option<(String, Option<Uuid>)>, Error> {
    let row = sqlx::query_as::<_, (String, Uuid, Option<Uuid>)>(
        "SELECT s.choice,s.message_id,m.app_id
        FROM selections s JOIN messages m ON m.id=s.message_id
        WHERE s.token=$1 AND m.identity_id=$2 AND m.conversation_id=$3 AND s.expires_at>now()
        AND m.status IN ('queued','unknown','sent','delivered','read')",
    )
    .bind(token)
    .bind(identity)
    .bind(conversation)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((choice, id, app)) = row {
        sqlx::query("DELETE FROM selections WHERE message_id=$1")
            .bind(id)
            .execute(tx)
            .await?;
        Ok(Some((choice, app)))
    } else {
        Ok(None)
    }
}

pub fn pairing_code() -> String {
    token()[..12].to_owned()
}
