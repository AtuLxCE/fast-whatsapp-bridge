use crate::{Db, Error};
use serde::Serialize;

#[derive(sqlx::FromRow)]
pub struct Callback {
    pub id: i64,
    pub attempts: i32,
    pub payload: String,
    pub callback_url: String,
    pub callback_secret: String,
    pub authorized: bool,
}

#[derive(Serialize)]
pub struct Completion {
    pub id: i64,
    pub attempts: i32,
    pub retryable: bool,
    pub error: Option<&'static str>,
}

pub async fn dispatch(
    db: &Db,
    completed: &[Completion],
    available: i64,
    per_app: i64,
) -> Result<Vec<Callback>, Error> {
    sqlx::query_as(
        "SELECT job_id AS id,attempt_no AS attempts,event_payload AS payload,
            target_url AS callback_url,target_secret AS callback_secret,allowed AS authorized
        FROM dispatch_callbacks($1,$2,$3)",
    )
    .bind(sqlx::types::Json(completed))
    .bind(available)
    .bind(per_app)
    .fetch_all(db)
    .await
}
