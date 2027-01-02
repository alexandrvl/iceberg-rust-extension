//! Fetch producer `/metrics` and merge them with the local REST registry.

use std::time::{Duration, Instant};

use crate::metrics::{ScrapePart, merge_scrapes};

use super::config::{MetricsProducer, ServerConfig};

const SCRAPE_TIMEOUT: Duration = Duration::from_secs(5);

/// Aggregated scrape. `reached_producer` is false when every configured producer failed.
pub(crate) struct Aggregate {
    pub body: String,
    pub reached_producer: bool,
}

pub(crate) async fn aggregate(config: &ServerConfig, local: &str) -> Aggregate {
    if config.metrics.producers.is_empty() {
        return Aggregate {
            body: local.to_string(),
            reached_producer: true,
        };
    }
    let token = config
        .metrics
        .producer_token
        .as_deref()
        .or(config.metrics.scrape_token.as_deref())
        .unwrap_or("");
    let client = reqwest::Client::builder()
        .timeout(SCRAPE_TIMEOUT)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let fetches = config.metrics.producers.iter().map(|producer| fetch_one(&client, producer, token));
    let parts = futures::future::join_all(fetches).await;
    let reached = parts.iter().any(|part| part.text.is_some());
    Aggregate {
        body: merge_scrapes(Some(local), &parts),
        reached_producer: reached,
    }
}

async fn fetch_one(client: &reqwest::Client, producer: &MetricsProducer, token: &str) -> ScrapePart {
    let instance = producer.instance.clone().unwrap_or_else(|| producer.url.clone());
    let url = metrics_url(&producer.url);
    let started = Instant::now();
    let text = match client.get(&url).bearer_auth(token).send().await {
        Ok(response) if response.status().is_success() => response.text().await.ok(),
        _ => None,
    };
    ScrapePart {
        role: producer.role.clone(),
        instance,
        duration_secs: started.elapsed().as_secs_f64(),
        text,
    }
}

fn metrics_url(base: &str) -> String {
    let base = base.trim_end_matches('/');
    if base.ends_with("/metrics") {
        base.to_string()
    } else {
        format!("{base}/metrics")
    }
}
