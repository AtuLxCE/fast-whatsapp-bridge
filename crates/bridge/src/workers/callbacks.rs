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
        if !finished.is_empty() {
            if store::finish(&app.db, &finished).await.is_err() {
                tracing::warn!(
                    "callback completion could not be recorded; leases can be reclaimed"
                );
            }
            finished.clear();
            delay = Duration::from_millis(2);
        }

        if *stop.borrow() {
            if let Some(Ok(outcome)) = requests.join_next().await {
                finished.push(outcome);
                continue;
            }
            if requests.is_empty() {
                break;
            }
            continue;
        }
        if requests.len() < CAPACITY {
            match store::claim(
                &app.db,
                (CAPACITY - requests.len()) as i64,
                app.callback_per_app,
            )
            .await
            {
                Ok(jobs) if !jobs.is_empty() => {
                    for job in jobs {
                        requests.spawn(deliver(app.clone(), job));
                    }
                    delay = Duration::from_millis(2);
                }
                Ok(_) => (),
                Err(_) => {
                    tracing::warn!("callback batch claim failed");
                    delay = Duration::from_millis(100);
                }
            }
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
    let Ok(bytes) = serde_json::to_vec(&job.payload) else {
        result.error = Some("invalid callback body");
        return result;
    };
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
