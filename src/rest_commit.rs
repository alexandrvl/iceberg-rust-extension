//! Atomic multi-table commits through the REST catalog endpoint
//! `POST /v1/{prefix}/transactions/commit` (feature `rest-multi-commit`).
//!
//! `iceberg-catalog-rest` defines the endpoint but exposes no method for it, so this is a
//! small standalone client. Auth is a static bearer token or none; the base URL and prefix
//! must match the catalog the tables were loaded from (see `GET /v1/config`).

use std::time::Duration;

use async_trait::async_trait;
use iceberg::{Error, ErrorKind, Result};
use serde::Serialize;

use crate::commit::{TableChange, TableCommitter, private};

/// REST `/transactions/commit` committer.
#[derive(Debug, Clone)]
pub struct RestCommitter {
    client: reqwest::Client,
    url: String,
    token: Option<String>,
    retries: u32,
}

#[derive(Serialize)]
struct CommitTransactionRequest<'a> {
    #[serde(rename = "table-changes")]
    table_changes: Vec<CommitTableRequest<'a>>,
}

#[derive(Serialize)]
struct CommitTableRequest<'a> {
    identifier: Identifier<'a>,
    requirements: &'a [iceberg::TableRequirement],
    updates: &'a [iceberg::TableUpdate],
}

#[derive(Serialize)]
struct Identifier<'a> {
    namespace: &'a [String],
    name: &'a str,
}

impl RestCommitter {
    /// `base_url` like `http://host:8181`, `prefix` from the catalog config (may be empty).
    pub fn new(base_url: &str, prefix: Option<&str>) -> Self {
        let base = base_url.trim_end_matches('/');
        let url = match prefix.filter(|p| !p.is_empty()) {
            Some(p) => format!("{base}/v1/{}/transactions/commit", p.trim_matches('/')),
            None => format!("{base}/v1/transactions/commit"),
        };
        Self {
            client: pooled_client(),
            url,
            token: None,
            retries: 3,
        }
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    /// Retries of transport errors / 5xx with the same `Idempotency-Key`.
    pub fn with_retries(mut self, n: u32) -> Self {
        self.retries = n;
        self
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// The JSON body sent for `changes` (exposed for tests / debugging).
    pub fn request_body(changes: &[TableChange]) -> Result<String> {
        let ns: Vec<Vec<String>> = changes.iter().map(|c| c.ident.namespace().clone().inner()).collect();
        let req = CommitTransactionRequest {
            table_changes: changes
                .iter()
                .zip(&ns)
                .map(|(c, ns)| CommitTableRequest {
                    identifier: Identifier {
                        namespace: ns,
                        name: c.ident.name(),
                    },
                    requirements: &c.requirements,
                    updates: &c.updates,
                })
                .collect(),
        };
        serde_json::to_string(&req).map_err(|e| Error::new(ErrorKind::Unexpected, "serialize commit").with_source(e))
    }
}

impl private::Sealed for RestCommitter {}

#[async_trait]
impl TableCommitter for RestCommitter {
    async fn commit(&self, changes: Vec<TableChange>) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let body = Self::request_body(&changes)?;
        // Same key on every retry: a server that already applied the commit returns the
        // original result instead of a conflict.
        let key = uuid::Uuid::now_v7().to_string();
        let mut attempt = 0;
        // Set once an attempt may have reached the server without us seeing the result.
        let mut uncertain = false;
        loop {
            attempt += 1;
            let mut req = self
                .client
                .post(&self.url)
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", &key)
                .body(body.clone());
            if let Some(t) = &self.token {
                req = req.bearer_auth(t);
            }
            let res = req.send().await;
            let retry = match res {
                Ok(r) => {
                    let status = r.status();
                    if status.is_success() {
                        return Ok(());
                    }
                    let text = r.text().await.unwrap_or_default();
                    match status.as_u16() {
                        409 if uncertain => {
                            // A previous attempt may have been applied; this 409 can be
                            // caused by our own commit. The caller must check.
                            return Err(Error::new(ErrorKind::CatalogCommitConflicts, format!("commit conflict: {text}"))
                                .with_context(crate::commit::COMMIT_STATE_UNKNOWN, "true"));
                        }
                        409 => {
                            return Err(Error::new(ErrorKind::CatalogCommitConflicts, format!("commit conflict: {text}")).with_retryable(true));
                        }
                        404 => return Err(Error::new(ErrorKind::TableNotFound, format!("commit: {text}"))),
                        500 | 502 | 503 | 504 => Error::new(ErrorKind::Unexpected, format!("commit state unknown (HTTP {status}): {text}")),
                        _ => return Err(Error::new(ErrorKind::Unexpected, format!("commit failed (HTTP {status}): {text}"))),
                    }
                }
                Err(e) => Error::new(ErrorKind::Unexpected, "commit request failed").with_source(e),
            };
            uncertain = true;
            if attempt > self.retries {
                return Err(retry.with_context(crate::commit::COMMIT_STATE_UNKNOWN, "true"));
            }
            tokio::time::sleep(Duration::from_millis(100 * (1 << attempt.min(6)))).await;
        }
    }

    fn atomic_multi_table(&self) -> bool {
        true
    }
}

/// One process-wide style client: idle pool timeout and an adaptive HTTP/2 window.
/// `with_client` still replaces it. There is no client-side cache of successful commits.
fn pooled_client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_idle_timeout(Duration::from_secs(90))
        .http2_adaptive_window(true)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}
