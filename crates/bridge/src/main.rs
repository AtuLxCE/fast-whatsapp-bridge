mod api;
mod routing;
mod workers;

use anyhow::{Context, ensure};
use bridge_core::{fits, phone, token};
use bridge_whatsapp::Provider;
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, watch};

#[derive(Clone)]
struct App(Arc<Runtime>);

impl std::ops::Deref for App {
    type Target = Runtime;
    fn deref(&self) -> &Runtime {
        &self.0
    }
}

struct Runtime {
    db: bridge_store::Db,
    ingress_db: bridge_store::Db,
    client: reqwest::Client,
    provider: Provider,
    channel: String,
    bot_phone: String,
    webhook_secret: String,
    verify_token: String,
    simulator_key: Option<String>,
    support: String,
    rate_limit: i32,
    callback_per_app: i64,
    wake: Wakeups,
    metrics: Metrics,
}

#[derive(Default)]
struct Wakeups {
    ingress: Notify,
    inbound: Notify,
    callback: Notify,
    send: Notify,
    status: Notify,
}

impl Wakeups {
    fn for_kind(&self, kind: &str) -> &Notify {
        match kind {
            "ingress" => &self.ingress,
            "inbound" => &self.inbound,
            "callback" => &self.callback,
            "send" => &self.send,
            _ => &self.status,
        }
    }
}

#[derive(Default)]
struct Metrics {
    ack: Histogram,
    routing: Histogram,
}

#[derive(Default)]
struct Histogram {
    counts: [AtomicU64; 12],
    total: AtomicU64,
    micros: AtomicU64,
}

impl Histogram {
    const LIMITS: [u64; 12] = [1, 2, 5, 10, 15, 18, 20, 25, 50, 100, 250, 1000];

    fn observe(&self, elapsed: Duration) {
        let us = elapsed.as_micros() as u64;
        let index = Self::LIMITS.partition_point(|ms| *ms * 1000 < us);
        if let Some(bucket) = self.counts.get(index) {
            bucket.fetch_add(1, Ordering::Relaxed);
        }
        self.total.fetch_add(1, Ordering::Relaxed);
        self.micros.fetch_add(us, Ordering::Relaxed);
    }

    fn render(&self, name: &str) -> String {
        let mut result = format!("# TYPE {name} histogram\n");
        let mut count = 0;
        for (limit, bucket) in Self::LIMITS.into_iter().zip(&self.counts) {
            count += bucket.load(Ordering::Relaxed);
            result.push_str(&format!(
                "{name}_bucket{{le=\"{}\"}} {count}\n",
                limit as f64 / 1000.0
            ));
        }
        let total = self.total.load(Ordering::Relaxed);
        let seconds = self.micros.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        result.push_str(&format!(
            "{name}_bucket{{le=\"+Inf\"}} {total}\n{name}_count {total}\n{name}_sum {seconds}\n"
        ));
        result
    }
}

fn required(name: &str) -> anyhow::Result<String> {
    env::var(name)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .with_context(|| format!("set {name}"))
}

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn callback_url(value: &str) -> anyhow::Result<reqwest::Url> {
    let url = reqwest::Url::parse(value)?;
    let insecure = setting("ALLOW_HTTP_CALLBACKS", "false") == "true";
    ensure!(
        url.scheme() == "https" || (insecure && url.scheme() == "http"),
        "callback must use HTTPS"
    );
    ensure!(
        url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "callback must have a host and exclude credentials and fragments"
    );
    Ok(url)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let args: Vec<_> = env::args().skip(1).collect();
    let database = bridge_store::connect(
        &required("DATABASE_URL")?,
        setting("DB_CONNECTIONS", "24").parse()?,
    )
    .await?;
    bridge_store::migrate(&database).await?;
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["app", mode @ ("create" | "ensure"), slug, url] => {
            ensure!(
                fits(slug, 24)
                    && slug
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
                "invalid application slug"
            );
            let url = callback_url(url)?;
            let key = env::var("APP_API_KEY").unwrap_or_else(|_| token());
            let secret = env::var("APP_CALLBACK_SECRET").unwrap_or_else(|_| token());
            ensure!(
                key.len() >= 24 && secret.len() >= 24,
                "application secrets must be at least 24 bytes"
            );
            let id = bridge_store::provision(
                &database,
                slug,
                url.as_str(),
                &key,
                &secret,
                *mode == "ensure",
            )
            .await?;
            if *mode == "create" {
                println!(
                    "{}",
                    serde_json::json!({"app_id":id,"api_key":key,"callback_secret":secret})
                );
            }
            return Ok(());
        }
        ["migrate"] => return Ok(()),
        [] | ["serve"] => (),
        _ => anyhow::bail!("usage: bridge-bridge [serve | migrate | app create SLUG CALLBACK_URL]"),
    }
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(8))
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(128)
        .build()?;
    let channel = required("WHATSAPP_PHONE_NUMBER_ID")?;
    ensure!(
        channel.bytes().all(|b| b.is_ascii_digit()) && channel.len() <= 32,
        "invalid phone number ID"
    );
    let bot_phone = phone(&required("WHATSAPP_BOT_PHONE")?)
        .context("invalid bot phone")?
        .to_owned();
    let (provider, simulator_key) = match setting("BRIDGE_PROVIDER", "meta").as_str() {
        "simulator" => {
            let key = required("SIMULATOR_KEY")?;
            ensure!(key.len() >= 24, "simulator key must be at least 24 bytes");
            (Provider::Simulator, Some(key))
        }
        "meta" => {
            let version = required("META_GRAPH_VERSION")?;
            let (major, minor) = version
                .strip_prefix('v')
                .and_then(|v| v.split_once('.'))
                .context("invalid Graph version")?;
            ensure!(
                major.parse::<u16>().is_ok() && minor.parse::<u16>().is_ok(),
                "invalid Graph version"
            );
            let url = format!("https://graph.facebook.com/{version}/{channel}/messages");
            (
                Provider::Meta {
                    client: client.clone(),
                    url,
                    token: required("META_ACCESS_TOKEN")?,
                },
                None,
            )
        }
        _ => anyhow::bail!("unknown BRIDGE_PROVIDER"),
    };
    let rate_limit = setting("APP_REQUESTS_PER_MINUTE", "6000").parse()?;
    let support = required("BRIDGE_SUPPORT")?;
    ensure!(
        fits(&support, 250) && rate_limit > 0,
        "invalid support contact or request limit"
    );
    let ingress_db = bridge_store::connect(
        &required("DATABASE_URL")?,
        setting("DB_INGRESS_CONNECTIONS", "4").parse()?,
    )
    .await?;
    let callback_per_app = setting("APP_CALLBACK_CONCURRENCY", "64").parse()?;
    ensure!(
        (1..=64).contains(&callback_per_app),
        "APP_CALLBACK_CONCURRENCY must be between 1 and 64"
    );
    let app = App(Arc::new(Runtime {
        db: database,
        ingress_db,
        client,
        provider,
        channel,
        bot_phone,
        rate_limit,
        callback_per_app,
        support,
        simulator_key,
        webhook_secret: required("META_APP_SECRET")?,
        verify_token: required("META_VERIFY_TOKEN")?,
        wake: Wakeups::default(),
        metrics: Metrics::default(),
    }));
    let listener = tokio::net::TcpListener::bind(setting("BRIDGE_BIND", "0.0.0.0:8098")).await?;
    let (shutdown, stopped) = watch::channel(false);
    let tasks = workers::start(&app, stopped);
    tracing::info!("bridge listening");
    let result = axum::serve(listener, api::router(app))
        .with_graceful_shutdown(async move {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! { _ = term.recv() => (), _ = tokio::signal::ctrl_c() => () }
            let _ = shutdown.send(true);
        })
        .await;
    for task in tasks {
        let _ = task.await;
    }
    result?;
    Ok(())
}
