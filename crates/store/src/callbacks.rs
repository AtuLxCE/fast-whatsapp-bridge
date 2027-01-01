use crate::{Db, Error};
use serde::Serialize;
use serde_json::Value;

#[derive(sqlx::FromRow)]
pub struct Callback {
    pub id: i64,
    pub attempts: i32,
    pub payload: Value,
    pub callback_url: String,
    pub callback_secret: String,
    pub authorized: bool,
}

pub async fn claim(db: &Db, available: i64, per_app: i64) -> Result<Vec<Callback>, Error> {
    let mut tx = db.begin().await?;
    // Serialize lease accounting across replicas, including older workers
    // during an upgrade. HTTP requests happen after the transaction commits.
    let taken: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(4147432304)")
        .fetch_one(&mut *tx)
        .await?;
    if !taken {
        return Ok(Vec::new());
    }
    // The literal bound keeps PostgreSQL's generic prepared plan on indexed
    // job updates, even when the queue is much deeper than the worker batch.
    let jobs = sqlx::query_as(
        "WITH active AS MATERIALIZED (
        SELECT app_id,count(*) AS in_flight FROM jobs
        WHERE kind='callback' AND state='pending' AND lease_until>now()
        GROUP BY app_id
    ), eligible_jobs AS (
        SELECT eligible.id,eligible.ready_at FROM applications a
        LEFT JOIN active ON active.app_id=a.id
        CROSS JOIN LATERAL (
            SELECT h.job_id AS id,h.ready_at FROM outbound_lane_heads h
            CROSS JOIN LATERAL (
                SELECT j.state,j.ready_at,j.lease_until FROM jobs j WHERE j.id=h.job_id
                LIMIT 1 FOR UPDATE SKIP LOCKED
            ) j
            WHERE h.kind='callback' AND h.app_id=a.id AND h.ready_at<=now()
              AND j.state='pending' AND j.ready_at<=now()
              AND (j.lease_until IS NULL OR j.lease_until<=now())
            ORDER BY h.ready_at,h.job_id
            LIMIT greatest(0,$2::bigint-coalesce(active.in_flight,0))
        ) eligible
        ORDER BY eligible.ready_at,eligible.id LIMIT 128
    ), candidates AS MATERIALIZED (
        SELECT id FROM eligible_jobs ORDER BY ready_at,id LIMIT $1
    ), leased AS (
        UPDATE jobs j SET attempts=j.attempts+1,lease_until=now()+interval '30 seconds'
        FROM candidates c WHERE j.id=c.id
        RETURNING j.id,j.attempts,j.lane,j.app_id,j.payload
    )
    SELECT l.id,l.attempts,l.payload,a.callback_url,a.callback_secret,
        EXISTS (
            SELECT 1 FROM sessions s JOIN memberships m ON m.id=s.membership_id
            JOIN tenants t ON t.id=m.tenant_id
            WHERE s.conversation_id=l.lane::uuid AND m.active AND t.app_id=l.app_id
        ) AS authorized
    FROM leased l JOIN applications a ON a.id=l.app_id",
    )
    .bind(available)
    .bind(per_app)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(jobs)
}

#[derive(Serialize)]
pub struct Completion {
    pub id: i64,
    pub attempts: i32,
    pub retryable: bool,
    pub error: Option<&'static str>,
}

pub async fn finish(db: &Db, results: &[Completion]) -> Result<(), Error> {
    if results.is_empty() {
        return Ok(());
    }
    // Lock jobs and then their lane heads in a consistent order. A successful
    // finish may advance a head while another transaction is adding to the lane.
    sqlx::query(
        "WITH results AS MATERIALIZED (
        SELECT * FROM jsonb_to_recordset($1)
            AS result(id bigint,attempts integer,retryable boolean,error text)
    ), owned AS MATERIALIZED (
        SELECT j.id,j.lane FROM results r JOIN jobs j ON j.id=r.id
        WHERE j.attempts=r.attempts AND j.state='pending' AND j.lease_until>now()
        ORDER BY j.lane FOR UPDATE OF j
    ), heads AS MATERIALIZED (
        SELECT h.job_id FROM owned o JOIN outbound_lane_heads h ON h.job_id=o.id
        WHERE h.kind='callback' ORDER BY h.lane FOR UPDATE OF h
    ), locked AS (SELECT count(*) FROM heads)
    UPDATE jobs AS j SET
        state=CASE WHEN r.error IS NULL THEN 'done'
            WHEN r.retryable AND r.attempts<8 THEN 'pending' ELSE 'dead' END,
        last_error=r.error, lease_until=NULL,
        ready_at=CASE WHEN r.retryable AND r.attempts<8
            THEN now()+make_interval(secs=>power(2,least(r.attempts,9))) ELSE j.ready_at END,
        completed_at=CASE WHEN r.retryable AND r.attempts<8 THEN NULL ELSE now() END,
        payload=CASE WHEN r.error IS NULL THEN '{}'::jsonb ELSE j.payload END
    FROM results r JOIN owned o ON o.id=r.id, locked
    WHERE j.id=o.id AND locked.count>0",
    )
    .bind(sqlx::types::Json(results))
    .execute(db)
    .await?;
    Ok(())
}
