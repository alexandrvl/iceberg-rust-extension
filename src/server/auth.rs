//! Static bearer-token decisions. The `tables` map is the exposure allowlist.

use serde_json::{Value, json};

use super::config::{ProcessRole, ServerConfig};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Read,
    Write,
}

impl Action {
    pub fn as_str(self) -> &'static str {
        match self {
            Action::Read => "read",
            Action::Write => "write",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AuthFailure {
    pub status: u16,
    pub body: Value,
}

/// `Ok` allows the request. Health and unrecognized paths are allowed here so the router
/// can answer them; protected paths are decided in the order fixed by the plan.
pub fn authorize(config: &ServerConfig, method: &str, path: &str, token: Option<&str>) -> Result<(), AuthFailure> {
    if is_health(method, path) {
        return Ok(());
    }
    if is_metrics(method, path) {
        return authorize_metrics(config, token);
    }
    let Some((table, action)) = route_action(method, path) else {
        return Ok(());
    };
    let Some(token) = token.filter(|t| !t.is_empty()) else {
        return Err(AuthFailure {
            status: 401,
            body: json!({"error": "missing_bearer_token"}),
        });
    };
    if !config.tables.contains_key(&table) {
        return Err(AuthFailure {
            status: 403,
            body: json!({"error": "table_not_exposed", "table": table}),
        });
    }
    if !known_token(config, token) {
        return Err(AuthFailure {
            status: 401,
            body: json!({"error": "invalid_token"}),
        });
    }
    if matches!(config.role, ProcessRole::Query | ProcessRole::Maintain) && action == Action::Write {
        return Err(AuthFailure {
            status: 403,
            body: json!({"error": "role_does_not_accept_writes", "role": config.role.as_str(), "table": table}),
        });
    }
    if token_in(token, &config.admin_tokens) {
        return Ok(());
    }
    let section = &config.tables[&table];
    let allowed = match action {
        Action::Read => token_in(token, &section.read_tokens),
        Action::Write => token_in(token, &section.write_tokens),
    };
    if allowed {
        Ok(())
    } else {
        Err(AuthFailure {
            status: 403,
            body: json!({"error": "forbidden", "table": table, "action": action.as_str()}),
        })
    }
}

pub fn is_health(method: &str, path: &str) -> bool {
    method.eq_ignore_ascii_case("GET") && (path == "/health" || path == "/v1/health")
}

pub fn is_metrics(method: &str, path: &str) -> bool {
    method.eq_ignore_ascii_case("GET") && (path == "/metrics" || path == "/v1/metrics")
}

fn authorize_metrics(config: &ServerConfig, token: Option<&str>) -> Result<(), AuthFailure> {
    if let Some(expected) = config.metrics.scrape_token.as_deref().filter(|t| !t.is_empty()) {
        let Some(token) = token.filter(|t| !t.is_empty()) else {
            return Err(AuthFailure {
                status: 401,
                body: json!({"error": "missing_bearer_token"}),
            });
        };
        if crate::metrics::token_eq(token, expected) {
            Ok(())
        } else {
            Err(AuthFailure {
                status: 401,
                body: json!({"error": "invalid_token"}),
            })
        }
    } else {
        authorize_known_token(config, token)
    }
}

fn authorize_known_token(config: &ServerConfig, token: Option<&str>) -> Result<(), AuthFailure> {
    let Some(token) = token.filter(|t| !t.is_empty()) else {
        return Err(AuthFailure {
            status: 401,
            body: json!({"error": "missing_bearer_token"}),
        });
    };
    if known_token(config, token) {
        Ok(())
    } else {
        Err(AuthFailure {
            status: 401,
            body: json!({"error": "invalid_token"}),
        })
    }
}

fn route_action(method: &str, path: &str) -> Option<(String, Action)> {
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if parts.len() < 4 || parts[0] != "v1" || parts[1] != "tables" {
        return None;
    }
    let table = format!("{}.{}", parts[2], parts[3]);
    let rest = &parts[4..];
    let action = match (method, rest) {
        ("POST", ["query"]) => Action::Read,
        ("GET", ["indexes"]) => Action::Read,
        ("POST", ["write"]) => Action::Write,
        ("POST", ["indexes"]) => Action::Write,
        ("POST", ["indexes", "refresh"]) => Action::Write,
        ("GET", ["properties"]) => Action::Read,
        ("PATCH", ["properties"]) => Action::Write,
        _ => return None,
    };
    Some((table, action))
}

fn known_token(config: &ServerConfig, token: &str) -> bool {
    let mut ok = token_in(token, &config.admin_tokens);
    for table in config.tables.values() {
        ok |= token_in(token, &table.read_tokens);
        ok |= token_in(token, &table.write_tokens);
    }
    ok
}

fn token_in(token: &str, list: &[String]) -> bool {
    let mut ok = false;
    for candidate in list {
        ok |= ct_eq(token.as_bytes(), candidate.as_bytes());
    }
    ok
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> ServerConfig {
        ServerConfig::from_yaml(
            r#"
server:
  listen: "127.0.0.1:8080"
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "wh"
  prefix: ""
  storage:
    type: local
admin_tokens: ["admin-token"]
tables:
  "ns.orders":
    write_mode: append
    allow_mode_override: false
    read_tokens: ["read-token"]
    write_tokens: ["write-token"]
"#,
        )
        .unwrap()
    }

    #[test]
    fn missing_and_unknown_tokens() {
        let cfg = config();
        let missing = authorize(&cfg, "POST", "/v1/tables/ns/orders/query", None).unwrap_err();
        assert_eq!(missing.status, 401);
        assert_eq!(missing.body["error"], "missing_bearer_token");
        let empty = authorize(&cfg, "POST", "/v1/tables/ns/orders/query", Some("")).unwrap_err();
        assert_eq!(empty.body["error"], "missing_bearer_token");
        let unknown = authorize(&cfg, "POST", "/v1/tables/ns/orders/query", Some("nope")).unwrap_err();
        assert_eq!(unknown.status, 401);
        assert_eq!(unknown.body["error"], "invalid_token");
    }

    #[test]
    fn read_token_cannot_write_and_unlisted_tables_stay_hidden() {
        let cfg = config();
        let forbidden = authorize(&cfg, "POST", "/v1/tables/ns/orders/write", Some("read-token")).unwrap_err();
        assert_eq!(forbidden.status, 403);
        assert_eq!(forbidden.body["error"], "forbidden");
        assert_eq!(forbidden.body["action"], "write");
        let write_on_read = authorize(&cfg, "POST", "/v1/tables/ns/orders/query", Some("write-token")).unwrap_err();
        assert_eq!(write_on_read.body["action"], "read");
        let hidden = authorize(&cfg, "POST", "/v1/tables/ns/other/query", Some("admin-token")).unwrap_err();
        assert_eq!(hidden.status, 403);
        assert_eq!(hidden.body["error"], "table_not_exposed");
        assert!(authorize(&cfg, "POST", "/v1/tables/ns/orders/query", Some("read-token")).is_ok());
        assert!(authorize(&cfg, "POST", "/v1/tables/ns/orders/write", Some("admin-token")).is_ok());
        assert!(authorize(&cfg, "POST", "/v1/tables/ns/orders/indexes", Some("write-token")).is_ok());
        let create_denied = authorize(&cfg, "POST", "/v1/tables/ns/orders/indexes", Some("read-token")).unwrap_err();
        assert_eq!(create_denied.body["action"], "write");
        assert!(authorize(&cfg, "GET", "/health", None).is_ok());
        let metrics_missing = authorize(&cfg, "GET", "/metrics", None).unwrap_err();
        assert_eq!(metrics_missing.status, 401);
        assert_eq!(metrics_missing.body["error"], "missing_bearer_token");
        assert!(authorize(&cfg, "GET", "/metrics", Some("read-token")).is_ok());
        assert!(authorize(&cfg, "GET", "/v1/metrics", Some("admin-token")).is_ok());
        let mut query = cfg.clone();
        query.apply_role(ProcessRole::Query);
        let blocked = authorize(&query, "POST", "/v1/tables/ns/orders/write", Some("admin-token")).unwrap_err();
        assert_eq!(blocked.status, 403);
        assert_eq!(blocked.body["error"], "role_does_not_accept_writes");
        assert!(authorize(&query, "POST", "/v1/tables/ns/orders/query", Some("read-token")).is_ok());
        let mut maintain = cfg.clone();
        maintain.apply_role(ProcessRole::Maintain);
        let maint_write = authorize(&maintain, "POST", "/v1/tables/ns/orders/indexes", Some("write-token")).unwrap_err();
        assert_eq!(maint_write.body["error"], "role_does_not_accept_writes");
        let metrics_bad = authorize(&cfg, "GET", "/metrics", Some("nope")).unwrap_err();
        assert_eq!(metrics_bad.body["error"], "invalid_token");
    }

    #[test]
    fn dedicated_scrape_token_rejects_table_tokens() {
        let mut cfg = config();
        cfg.metrics.scrape_token = Some("scrape-token".into());
        assert!(authorize(&cfg, "GET", "/health", None).is_ok());
        let missing = authorize(&cfg, "GET", "/metrics", None).unwrap_err();
        assert_eq!(missing.status, 401);
        assert_eq!(missing.body["error"], "missing_bearer_token");
        let admin = authorize(&cfg, "GET", "/metrics", Some("admin-token")).unwrap_err();
        assert_eq!(admin.status, 401);
        assert_eq!(admin.body["error"], "invalid_token");
        let read = authorize(&cfg, "GET", "/v1/metrics", Some("read-token")).unwrap_err();
        assert_eq!(read.body["error"], "invalid_token");
        assert!(authorize(&cfg, "GET", "/metrics", Some("scrape-token")).is_ok());
        assert!(authorize(&cfg, "GET", "/v1/metrics", Some("scrape-token")).is_ok());
    }
}
