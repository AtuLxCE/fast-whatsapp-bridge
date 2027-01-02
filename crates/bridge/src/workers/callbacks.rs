use crate::App;
use bridge_core::sign;
use bridge_store::callbacks::{self as store, Callback, Completion};
use chrono::Utc;
use std::time::Duration;
use tokio::{sync::watch, task::JoinSet};

pub(super) const CAPACITY: usize = 128;

pub async fn run(app: App, mut stop: watch::Receiver<bool>) {
    let mut requests = JoinSet::new();
    let mut finished = Vec::with_capacity(CAPACITY);
    let mut delay = Duration::from_millis(2);
    loop {
        let wake = app.wake.callback.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();

        while let Some(result) = requests.try_join_next() {
            if let Ok(outcome) = result {
                finished.push(outcome);
            }
        }
        let stopping = *stop.borrow();
        let available = if stopping {
            0
        } else {
            CAPACITY - requests.len()
        };
        if available > 0 || !finished.is_empty() {
            match store::dispatch(&app.db, &finished, available as i64, app.callback_per_app).await
            {
                Ok(jobs) => {
                    if !jobs.is_empty() || !finished.is_empty() {
                        delay = Duration::from_millis(2);
                    }
                    for job in jobs {
                        requests.spawn(deliver(app.clone(), job));
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        db_code=?error.as_database_error().and_then(|e| e.code()),
                        "callback batch could not be dispatched; leases can be reclaimed"
                    );
                    delay = Duration::from_millis(100);
                }
            }
            finished.clear();
        }
        if stopping {
            match requests.join_next().await {
                Some(Ok(outcome)) => finished.push(outcome),
                Some(Err(_)) => (),
                None => break,
            }
            continue;
        }
        tokio::select! {
            _ = stop.changed() => (),
            _ = wake => (),
            _ = tokio::time::sleep(delay) => {
                delay = (delay * 2).min(Duration::from_millis(100));
            },
            result = requests.join_next(), if !requests.is_empty() => {
                if let Some(Ok(outcome)) = result { finished.push(outcome); }
            }
        }
    }
}

async fn deliver(app: App, job: Callback) -> Completion {
    let mut result = Completion {
        id: job.id,
        attempts: job.attempts,
        error: None,
        retryable: false,
    };
    if !job.authorized {
        return result;
    }
    let Ok(url) = crate::callback_url(&job.callback_url) else {
        result.error = Some("invalid callback URL");
        return result;
    };
    let bytes = job.payload.into_bytes();
    let timestamp = Utc::now().timestamp().to_string();
    let signature = sign(&job.callback_secret, &[timestamp.as_bytes(), b".", &bytes]);
    match app
        .client
        .post(url)
        .header("content-type", "application/json")
        .header("x-bridge-timestamp", timestamp)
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
            result.error = Some("retryable callback response");
            result.retryable = true;
        }
        Ok(_) => result.error = Some("callback refused event"),
        Err(_) => {
            result.error = Some("callback transport error");
            result.retryable = true;
        }
    }
    result
}
