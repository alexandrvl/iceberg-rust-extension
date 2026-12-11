//! Windowed ingestion: route resolution, the byte ledger, and ring admission.
//!
//! Loading config builds one [`IngestPlan`]. [`budget`] reserves decode, retained, and scratch
//! credits without waiting. [`ring`] admits requests into fixed slots. The HTTP write handler
//! does not read either yet, so `group_commit_linger_ms` still groups every append and
//! merge-on-read.

pub(crate) mod budget;
pub(crate) mod hub;
pub(crate) mod resolve;
pub(crate) mod ring;
pub(crate) mod rows;
pub(crate) mod worker;

use std::collections::{BTreeMap, HashSet};

use iceberg::Result;

use super::config::{IngestBufferSection, OnDuplicate, ServerConfig, TableIngestSection};
use crate::error::invalid;
use crate::mutate::WriteMode;

/// Monotonic clock for admission tests. Windows are measured from this, not from wall time.
/// Test-only until ring admission calls it.
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct ManualClock {
    now_ms: u64,
}

#[cfg(test)]
impl ManualClock {
    pub(crate) fn new() -> Self {
        Self { now_ms: 0 }
    }

    pub(crate) fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Move to `ms`. The same instant is a no-op. An earlier instant is refused.
    pub(crate) fn advance_to(&mut self, ms: u64) -> Result<()> {
        if ms < self.now_ms {
            return Err(invalid(format!("manual clock cannot move from {} ms back to {ms} ms", self.now_ms)));
        }
        self.now_ms = ms;
        Ok(())
    }
}

/// How `/write` will be dispatched once the ring is connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IngestRoute {
    /// Today's `WriteGroups` path for append and merge-on-read. Merge-on-write stays direct.
    Legacy,
    /// One request, one mutation. No linger and no ring.
    StrictOff,
    /// Admitted to [`ResolvedTableIngest::ring`].
    Ring,
}

/// Private rings are per table. A shared name is one physical ring inside this process.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum RingId {
    Private(String),
    Shared(String),
}

/// Limits that every member of one physical ring must resolve to the same values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RingPhysical {
    pub window_ms: u64,
    pub bucket_max_rows: u64,
    pub bucket_max_bytes: u64,
    pub bucket_max_requests: u64,
    pub ring_depth: u64,
    pub bucket_max_tables: u64,
}

/// Process pools. Present only when at least one table resolves to [`IngestRoute::Ring`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IngestPools {
    pub decode_pool_bytes: u64,
    pub retained_pool_bytes: u64,
    pub flush_pool_bytes: u64,
    pub scratch_per_flush_bytes: u64,
    pub max_decoders: u64,
    pub max_concurrent_flushes: u64,
    pub flush_timeout_ms: u64,
    pub drain_timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedTableIngest {
    pub route: IngestRoute,
    /// Set only for [`IngestRoute::Ring`]. A `shared_group` on a legacy or strict table is ignored.
    pub ring: Option<RingId>,
    pub on_duplicate: OnDuplicate,
    /// Whole-list override of the server value. Appends are never deduplicated, even when this is set.
    pub buffer_modes: Vec<WriteMode>,
    pub table_max_retained_bytes: u64,
    pub physical: RingPhysical,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RingDescription {
    pub id: RingId,
    pub physical: RingPhysical,
    /// Table keys (`namespace.table`), sorted.
    pub members: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IngestPlan {
    pub pools: Option<IngestPools>,
    pub tables: BTreeMap<String, ResolvedTableIngest>,
    pub rings: BTreeMap<RingId, RingDescription>,
}

pub(crate) fn resolve(config: &ServerConfig) -> Result<IngestPlan> {
    let server = &config.server.ingest_buffer;
    check_server_positive(server)?;
    check_modes("server.ingest_buffer.buffer_modes", &server.buffer_modes)?;

    let mut tables = BTreeMap::new();
    let mut grouped: BTreeMap<RingId, Vec<(String, RingPhysical)>> = BTreeMap::new();
    let mut any_ring = false;

    for (key, section) in &config.tables {
        let ingest = &section.ingest_buffer;
        check_table_override_positive(key, ingest)?;
        let shared = match &ingest.shared_group {
            Some(name) => Some(normalize_group(key, name)?),
            None => None,
        };
        let physical = physical_of(server, ingest);
        let retained = ingest.table_max_retained_bytes.unwrap_or(server.table_max_retained_bytes);
        check_resolved_bytes(key, &physical, retained, server.retained_pool_bytes)?;
        let modes = ingest.buffer_modes.clone().unwrap_or_else(|| server.buffer_modes.clone());
        check_modes(&format!("{key} ingest_buffer.buffer_modes"), &modes)?;

        let route = match ingest.enabled.or(server.enabled) {
            None => IngestRoute::Legacy,
            Some(false) => IngestRoute::StrictOff,
            Some(true) => IngestRoute::Ring,
        };
        let ring = if route == IngestRoute::Ring {
            any_ring = true;
            check_window(key, physical.window_ms, config.server.request_timeout_secs)?;
            let id = match &shared {
                Some(name) => RingId::Shared(name.clone()),
                None => RingId::Private(key.clone()),
            };
            grouped.entry(id.clone()).or_default().push((key.clone(), physical));
            Some(id)
        } else {
            None
        };
        tables.insert(
            key.clone(),
            ResolvedTableIngest {
                route,
                ring,
                on_duplicate: ingest.on_duplicate.unwrap_or(server.on_duplicate),
                buffer_modes: modes,
                table_max_retained_bytes: retained,
                physical,
            },
        );
    }

    let mut rings = BTreeMap::new();
    for (id, mut members) in grouped {
        members.sort_by(|a, b| a.0.cmp(&b.0));
        if let RingId::Shared(ref group) = id {
            physical_mismatch(group, &members)?;
        }
        let physical = members[0].1;
        let member_names = members.into_iter().map(|(name, _)| name).collect();
        rings.insert(
            id.clone(),
            RingDescription {
                id,
                physical,
                members: member_names,
            },
        );
    }

    let pools = any_ring.then_some(IngestPools {
        decode_pool_bytes: server.decode_pool_bytes,
        retained_pool_bytes: server.retained_pool_bytes,
        flush_pool_bytes: server.flush_pool_bytes,
        scratch_per_flush_bytes: server.scratch_per_flush_bytes,
        max_decoders: server.max_decoders,
        max_concurrent_flushes: server.max_concurrent_flushes,
        flush_timeout_ms: server.flush_timeout_ms,
        drain_timeout_ms: server.drain_timeout_ms,
    });
    Ok(IngestPlan { pools, tables, rings })
}

fn physical_of(server: &IngestBufferSection, table: &TableIngestSection) -> RingPhysical {
    RingPhysical {
        window_ms: table.window_ms.unwrap_or(server.window_ms),
        bucket_max_rows: table.bucket_max_rows.unwrap_or(server.bucket_max_rows),
        bucket_max_bytes: table.bucket_max_bytes.unwrap_or(server.bucket_max_bytes),
        bucket_max_requests: table.bucket_max_requests.unwrap_or(server.bucket_max_requests),
        ring_depth: table.ring_depth.unwrap_or(server.ring_depth),
        bucket_max_tables: table.bucket_max_tables.unwrap_or(server.bucket_max_tables),
    }
}

fn check_server_positive(buf: &IngestBufferSection) -> Result<()> {
    for (field, value) in [
        ("window_ms", buf.window_ms),
        ("bucket_max_rows", buf.bucket_max_rows),
        ("bucket_max_bytes", buf.bucket_max_bytes),
        ("bucket_max_requests", buf.bucket_max_requests),
        ("ring_depth", buf.ring_depth),
        ("bucket_max_tables", buf.bucket_max_tables),
        ("table_max_retained_bytes", buf.table_max_retained_bytes),
        ("decode_pool_bytes", buf.decode_pool_bytes),
        ("retained_pool_bytes", buf.retained_pool_bytes),
        ("flush_pool_bytes", buf.flush_pool_bytes),
        ("scratch_per_flush_bytes", buf.scratch_per_flush_bytes),
        ("max_decoders", buf.max_decoders),
        ("max_concurrent_flushes", buf.max_concurrent_flushes),
        ("flush_timeout_ms", buf.flush_timeout_ms),
        ("drain_timeout_ms", buf.drain_timeout_ms),
    ] {
        if value == 0 {
            return Err(invalid(format!("server.ingest_buffer.{field} must be > 0")));
        }
    }
    if buf.scratch_per_flush_bytes > buf.flush_pool_bytes {
        return Err(invalid("server.ingest_buffer.scratch_per_flush_bytes must be <= flush_pool_bytes"));
    }
    Ok(())
}

fn check_table_override_positive(key: &str, table: &TableIngestSection) -> Result<()> {
    for (field, value) in [
        ("window_ms", table.window_ms),
        ("bucket_max_rows", table.bucket_max_rows),
        ("bucket_max_bytes", table.bucket_max_bytes),
        ("bucket_max_requests", table.bucket_max_requests),
        ("ring_depth", table.ring_depth),
        ("bucket_max_tables", table.bucket_max_tables),
        ("table_max_retained_bytes", table.table_max_retained_bytes),
    ] {
        if value == Some(0) {
            return Err(invalid(format!("{key} ingest_buffer.{field} must be > 0")));
        }
    }
    Ok(())
}

fn check_resolved_bytes(key: &str, physical: &RingPhysical, retained_limit: u64, pool: u64) -> Result<()> {
    if physical.bucket_max_bytes > pool {
        return Err(invalid(format!(
            "{key} ingest_buffer.bucket_max_bytes ({}) exceeds retained_pool_bytes ({pool})",
            physical.bucket_max_bytes
        )));
    }
    if retained_limit > pool {
        return Err(invalid(format!(
            "{key} ingest_buffer.table_max_retained_bytes ({retained_limit}) exceeds retained_pool_bytes ({pool})"
        )));
    }
    Ok(())
}

fn check_window(key: &str, window_ms: u64, request_timeout_secs: u64) -> Result<()> {
    let Some(timeout_ms) = request_timeout_secs.checked_mul(1000) else {
        return Err(invalid("server.request_timeout_secs overflows when converted to milliseconds"));
    };
    if window_ms >= timeout_ms {
        return Err(invalid(format!(
            "{key} ingest_buffer.window_ms ({window_ms}) must be > 0 and < request_timeout_secs * 1000 ({timeout_ms})"
        )));
    }
    Ok(())
}

fn check_modes(what: &str, modes: &[WriteMode]) -> Result<()> {
    if modes.is_empty() {
        return Err(invalid(format!("{what} must name at least one mode")));
    }
    let mut seen = HashSet::new();
    for mode in modes {
        if !seen.insert(*mode) {
            return Err(invalid(format!("{what} lists {} more than once", mode_name(*mode))));
        }
    }
    Ok(())
}

fn mode_name(mode: WriteMode) -> &'static str {
    match mode {
        WriteMode::Append => "append",
        WriteMode::MergeOnRead => "merge_on_read",
        WriteMode::MergeOnWrite => "merge_on_write",
    }
}

fn normalize_group(key: &str, name: &str) -> Result<String> {
    if name.is_empty() || name.chars().all(char::is_whitespace) {
        return Err(invalid(format!("{key} ingest_buffer.shared_group must be a nonempty name")));
    }
    Ok(name.to_string())
}

fn physical_mismatch(group: &str, members: &[(String, RingPhysical)]) -> Result<()> {
    if members.len() < 2 {
        return Ok(());
    }
    let mut parts = Vec::new();
    push_if_diff(&mut parts, "window_ms", members, |p| p.window_ms);
    push_if_diff(&mut parts, "bucket_max_rows", members, |p| p.bucket_max_rows);
    push_if_diff(&mut parts, "bucket_max_bytes", members, |p| p.bucket_max_bytes);
    push_if_diff(&mut parts, "bucket_max_requests", members, |p| p.bucket_max_requests);
    push_if_diff(&mut parts, "ring_depth", members, |p| p.ring_depth);
    push_if_diff(&mut parts, "bucket_max_tables", members, |p| p.bucket_max_tables);
    if parts.is_empty() {
        Ok(())
    } else {
        Err(invalid(format!("ingest group {group:?}: {}", parts.join("; "))))
    }
}

fn push_if_diff(parts: &mut Vec<String>, field: &str, members: &[(String, RingPhysical)], get: impl Fn(&RingPhysical) -> u64) {
    let first = get(&members[0].1);
    if members.iter().all(|(_, physical)| get(physical) == first) {
        return;
    }
    let values = members
        .iter()
        .map(|(table, physical)| format!("{table}={}", get(physical)))
        .collect::<Vec<_>>()
        .join(", ");
    parts.push(format!("{field} differs: {values}"));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutate::WriteMode;
    use crate::server::config::{
        DEFAULT_BUCKET_MAX_BYTES, DEFAULT_BUCKET_MAX_REQUESTS, DEFAULT_BUCKET_MAX_ROWS, DEFAULT_BUCKET_MAX_TABLES, DEFAULT_DECODE_POOL_BYTES,
        DEFAULT_DRAIN_TIMEOUT_MS, DEFAULT_FLUSH_POOL_BYTES, DEFAULT_FLUSH_TIMEOUT_MS, DEFAULT_INGEST_RING_DEPTH, DEFAULT_INGEST_WINDOW_MS,
        DEFAULT_MAX_CONCURRENT_FLUSHES, DEFAULT_MAX_DECODERS, DEFAULT_RETAINED_POOL_BYTES, DEFAULT_SCRATCH_PER_FLUSH_BYTES, DEFAULT_TABLE_MAX_RETAINED_BYTES,
        OnDuplicate, ServerConfig,
    };

    fn yaml(server_extra: &str, tables: &str) -> String {
        format!(
            r#"
server:
  listen: "127.0.0.1:8080"
  request_timeout_secs: 30
  {server_extra}
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "wh"
  prefix: ""
  storage:
    type: local
tables:
{tables}
"#
        )
    }

    fn append_table(key: &str, extra: &str) -> String {
        format!(
            r#"
  "{key}":
    write_mode: append
    allow_mode_override: false
    {extra}
"#
        )
    }

    fn load(server_extra: &str, tables: &str) -> Result<ServerConfig> {
        ServerConfig::from_yaml(&yaml(server_extra, tables))
    }

    fn plan_of(cfg: &ServerConfig) -> IngestPlan {
        cfg.resolve_ingest().unwrap()
    }

    fn substitute_placeholders(text: &str) -> String {
        let mut out = String::new();
        let mut rest = text;
        while let Some(start) = rest.find("${") {
            out.push_str(&rest[..start]);
            let after = &rest[start + 2..];
            let end = after.find('}').expect("unclosed config placeholder");
            out.push_str("placeholder");
            rest = &after[end + 1..];
        }
        out.push_str(rest);
        out
    }

    fn error_text(err: &iceberg::Error) -> String {
        let mut text = err.to_string();
        let mut source = std::error::Error::source(err);
        while let Some(next) = source {
            text.push(' ');
            text.push_str(&next.to_string());
            source = next.source();
        }
        text
    }

    #[test]
    fn manual_clock_is_monotonic() {
        let mut clock = ManualClock::new();
        assert_eq!(clock.now_ms(), 0);
        clock.advance_to(100).unwrap();
        clock.advance_to(100).unwrap();
        assert_eq!(clock.now_ms(), 100);
        let err = clock.advance_to(99).unwrap_err();
        assert!(err.to_string().contains("99"), "{err}");
        assert_eq!(clock.now_ms(), 100);
    }

    #[test]
    fn old_yaml_stays_legacy_and_does_not_activate_pools() {
        let cfg = load("", &append_table("ns.orders", "")).unwrap();
        assert_eq!(cfg.server.group_commit_linger_ms, 0);
        assert_eq!(cfg.server.group_commit_max_batch_rows, 50_000);
        let plan = plan_of(&cfg);
        assert!(plan.pools.is_none());
        assert!(plan.rings.is_empty());
        let table = &plan.tables["ns.orders"];
        assert_eq!(table.route, IngestRoute::Legacy);
        assert!(table.ring.is_none());
        assert_eq!(table.on_duplicate, OnDuplicate::RejectRequest);
        assert_eq!(table.buffer_modes, vec![WriteMode::Append, WriteMode::MergeOnRead]);
    }

    #[test]
    fn load_test_meter_table_uses_the_ring() {
        let raw = include_str!("../../../load-test/config/iceberg-rest.yaml");
        let cfg = ServerConfig::from_yaml(&substitute_placeholders(raw)).unwrap();
        assert!(cfg.server.ingest_buffer.enabled.is_none());
        assert_eq!(cfg.server.ingest_buffer.max_decoders, 16);
        let plan = plan_of(&cfg);
        let pools = plan.pools.expect("ring activates pools");
        assert_eq!(pools.retained_pool_bytes, DEFAULT_RETAINED_POOL_BYTES);
        assert_eq!(pools.max_decoders, 16);
        let table = &plan.tables["metering.meter_readings"];
        assert_eq!(table.route, IngestRoute::Ring);
        assert_eq!(table.ring, Some(RingId::Private("metering.meter_readings".into())));
        assert_eq!(table.on_duplicate, OnDuplicate::RejectRequest);
        assert_eq!(table.physical.window_ms, 500);
        assert_eq!(table.physical.bucket_max_rows, 50_000);
        assert_eq!(table.physical.bucket_max_bytes, 33_554_432);
        assert_eq!(table.physical.ring_depth, 6);
        assert_eq!(table.table_max_retained_bytes, 100_663_296);
        assert!(table.table_max_retained_bytes <= pools.retained_pool_bytes);
        assert!(table.physical.bucket_max_bytes <= table.table_max_retained_bytes);
    }

    #[test]
    fn canary_routes_one_table_to_each_path() {
        let tables = format!(
            "{}{}{}",
            append_table("ns.a", "ingest_buffer:\n      enabled: true"),
            append_table("ns.b", "ingest_buffer:\n      enabled: false"),
            append_table("ns.c", ""),
        );
        let cfg = load(
            "group_commit_linger_ms: 20\n  group_commit_max_batch_rows: 100\n  ingest_buffer:\n    decode_pool_bytes: 33554432",
            &tables,
        )
        .unwrap();
        assert_eq!(cfg.server.group_commit_linger_ms, 20);
        assert_eq!(cfg.server.group_commit_max_batch_rows, 100);
        assert!(cfg.server.ingest_buffer.enabled.is_none());
        let plan = plan_of(&cfg);
        assert_eq!(plan.tables["ns.a"].route, IngestRoute::Ring);
        assert_eq!(plan.tables["ns.a"].ring, Some(RingId::Private("ns.a".into())));
        assert_eq!(plan.tables["ns.b"].route, IngestRoute::StrictOff);
        assert!(plan.tables["ns.b"].ring.is_none());
        assert_eq!(plan.tables["ns.c"].route, IngestRoute::Legacy);
        assert!(plan.tables["ns.c"].ring.is_none());
        assert_eq!(plan.rings.len(), 1);
        assert_eq!(plan.rings[&RingId::Private("ns.a".into())].members, vec!["ns.a".to_string()]);
        let pools = plan.pools.expect("the enabled table activates pools");
        assert_eq!(pools.decode_pool_bytes, 33_554_432);
        assert_eq!(pools.retained_pool_bytes, DEFAULT_RETAINED_POOL_BYTES);
    }

    #[test]
    fn table_enabled_wins_over_server_enabled() {
        let cases = [
            ("", "ingest_buffer:\n      enabled: true", IngestRoute::Ring),
            (
                "ingest_buffer:\n    enabled: true",
                "ingest_buffer:\n      enabled: false",
                IngestRoute::StrictOff,
            ),
            ("ingest_buffer:\n    enabled: false", "", IngestRoute::StrictOff),
            ("ingest_buffer:\n    enabled: false", "ingest_buffer:\n      enabled: true", IngestRoute::Ring),
            ("ingest_buffer:\n    enabled: true", "", IngestRoute::Ring),
            ("", "ingest_buffer:\n      enabled: false", IngestRoute::StrictOff),
        ];
        for (server, table, expect) in cases {
            let cfg = load(server, &append_table("ns.orders", table)).unwrap();
            let plan = plan_of(&cfg);
            assert_eq!(plan.tables["ns.orders"].route, expect, "server={server:?} table={table:?}");
            assert_eq!(plan.pools.is_some(), expect == IngestRoute::Ring);
        }
    }

    #[test]
    fn enabled_ring_uses_built_in_defaults() {
        let cfg = load("ingest_buffer:\n    enabled: true", &append_table("ns.orders", "")).unwrap();
        let plan = plan_of(&cfg);
        let table = &plan.tables["ns.orders"];
        assert_eq!(
            table.physical,
            RingPhysical {
                window_ms: DEFAULT_INGEST_WINDOW_MS,
                bucket_max_rows: DEFAULT_BUCKET_MAX_ROWS,
                bucket_max_bytes: DEFAULT_BUCKET_MAX_BYTES,
                bucket_max_requests: DEFAULT_BUCKET_MAX_REQUESTS,
                ring_depth: DEFAULT_INGEST_RING_DEPTH,
                bucket_max_tables: DEFAULT_BUCKET_MAX_TABLES,
            }
        );
        assert_eq!(table.table_max_retained_bytes, DEFAULT_TABLE_MAX_RETAINED_BYTES);
        let pools = plan.pools.unwrap();
        assert_eq!(pools.decode_pool_bytes, DEFAULT_DECODE_POOL_BYTES);
        assert_eq!(pools.retained_pool_bytes, DEFAULT_RETAINED_POOL_BYTES);
        assert_eq!(pools.flush_pool_bytes, DEFAULT_FLUSH_POOL_BYTES);
        assert_eq!(pools.scratch_per_flush_bytes, DEFAULT_SCRATCH_PER_FLUSH_BYTES);
        assert_eq!(pools.max_decoders, DEFAULT_MAX_DECODERS);
        assert_eq!(pools.max_concurrent_flushes, DEFAULT_MAX_CONCURRENT_FLUSHES);
        assert_eq!(pools.flush_timeout_ms, DEFAULT_FLUSH_TIMEOUT_MS);
        assert_eq!(pools.drain_timeout_ms, DEFAULT_DRAIN_TIMEOUT_MS);
    }

    #[test]
    fn shared_group_is_one_ring_and_private_rings_stay_separate() {
        let tables = r#"
  "ns.meter":
    write_mode: merge_on_read
    allow_mode_override: false
    primary_key: ["id"]
    ingest_buffer:
      enabled: true
      shared_group: telemetry
      on_duplicate: reject_request
      table_max_retained_bytes: 1000
  "ns.alerts":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      shared_group: telemetry
      on_duplicate: first_wins
      buffer_modes: [append]
      table_max_retained_bytes: 2000
  "ns.audit":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      shared_group: audit
      window_ms: 40
  "ns.solo":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      window_ms: 15
"#;
        let cfg = load("ingest_buffer:\n    enabled: true\n    window_ms: 25", tables).unwrap();
        let plan = plan_of(&cfg);
        let telemetry = &plan.rings[&RingId::Shared("telemetry".into())];
        assert_eq!(telemetry.members, vec!["ns.alerts".to_string(), "ns.meter".to_string()]);
        assert_eq!(telemetry.physical.window_ms, 25);
        assert_eq!(plan.tables["ns.meter"].on_duplicate, OnDuplicate::RejectRequest);
        assert_eq!(plan.tables["ns.alerts"].on_duplicate, OnDuplicate::FirstWins);
        assert_eq!(plan.tables["ns.alerts"].buffer_modes, vec![WriteMode::Append]);
        assert_eq!(plan.tables["ns.meter"].buffer_modes, vec![WriteMode::Append, WriteMode::MergeOnRead]);
        assert_eq!(plan.tables["ns.meter"].table_max_retained_bytes, 1000);
        assert_eq!(plan.tables["ns.alerts"].table_max_retained_bytes, 2000);
        assert_eq!(plan.tables["ns.audit"].ring, Some(RingId::Shared("audit".into())));
        assert_eq!(plan.tables["ns.audit"].physical.window_ms, 40);
        assert_eq!(plan.tables["ns.solo"].ring, Some(RingId::Private("ns.solo".into())));
        assert_eq!(plan.tables["ns.solo"].physical.window_ms, 15);
        assert_eq!(plan.rings.len(), 3);
        assert_eq!(cfg.tables["ns.meter"].write_mode, WriteMode::MergeOnRead);
        assert_eq!(cfg.tables["ns.alerts"].write_mode, WriteMode::Append);
    }

    #[test]
    fn non_ring_tables_do_not_join_a_shared_group() {
        let tables = r#"
  "ns.legacy":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      shared_group: telemetry
  "ns.strict":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: false
      shared_group: telemetry
  "ns.meter":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      shared_group: telemetry
"#;
        let cfg = load("", tables).unwrap();
        let plan = plan_of(&cfg);
        assert_eq!(plan.tables["ns.legacy"].route, IngestRoute::Legacy);
        assert!(plan.tables["ns.legacy"].ring.is_none());
        assert_eq!(plan.tables["ns.strict"].route, IngestRoute::StrictOff);
        assert!(plan.tables["ns.strict"].ring.is_none());
        let ring = &plan.rings[&RingId::Shared("telemetry".into())];
        assert_eq!(ring.members, vec!["ns.meter".to_string()]);
        assert_eq!(cfg.tables["ns.legacy"].ingest_buffer.shared_group.as_deref(), Some("telemetry"));
    }

    #[test]
    fn shared_group_mismatch_names_the_group_tables_and_field() {
        let tables = r#"
  "ns.meter":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      shared_group: telemetry
      window_ms: 20
  "ns.alerts":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      shared_group: telemetry
      window_ms: 30
      ring_depth: 2
"#;
        let err = load("ingest_buffer:\n    enabled: true\n    ring_depth: 4", tables).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("telemetry"), "{msg}");
        assert!(msg.contains("window_ms"), "{msg}");
        assert!(msg.contains("ring_depth"), "{msg}");
        assert!(msg.contains("ns.alerts=30"), "{msg}");
        assert!(msg.contains("ns.meter=20"), "{msg}");
        assert!(msg.contains("ns.alerts=2"), "{msg}");
        assert!(msg.contains("ns.meter=4"), "{msg}");
    }

    #[test]
    fn inherited_physical_settings_match_inside_a_group() {
        let tables = r#"
  "ns.alerts":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      shared_group: telemetry
      window_ms: 40
  "ns.meter":
    write_mode: append
    allow_mode_override: false
    ingest_buffer:
      enabled: true
      shared_group: telemetry
"#;
        let cfg = load("ingest_buffer:\n    window_ms: 40", tables).unwrap();
        let plan = plan_of(&cfg);
        assert_eq!(plan.tables["ns.meter"].physical.window_ms, 40);
        assert_eq!(plan.rings[&RingId::Shared("telemetry".into())].physical.window_ms, 40);
    }

    #[test]
    fn oversized_window_is_rejected_only_for_a_ring_route() {
        let strict = load("ingest_buffer:\n    enabled: false\n    window_ms: 30000", &append_table("ns.orders", "")).unwrap();
        assert_eq!(plan_of(&strict).tables["ns.orders"].route, IngestRoute::StrictOff);

        let err = load("ingest_buffer:\n    enabled: true\n    window_ms: 30000", &append_table("ns.orders", "")).unwrap_err();
        assert!(err.to_string().contains("window_ms"), "{err}");
        assert!(err.to_string().contains("30000"), "{err}");

        load("ingest_buffer:\n    enabled: true\n    window_ms: 29999", &append_table("ns.orders", "")).unwrap();
    }

    #[test]
    fn zero_and_inconsistent_limits_are_rejected() {
        let orders = append_table("ns.orders", "ingest_buffer:\n      enabled: true");
        let cases = [
            ("ingest_buffer:\n    window_ms: 0", "window_ms"),
            ("ingest_buffer:\n    bucket_max_tables: 0", "bucket_max_tables"),
            (
                "ingest_buffer:\n    scratch_per_flush_bytes: 10\n    flush_pool_bytes: 9",
                "scratch_per_flush_bytes",
            ),
            ("ingest_buffer:\n    retained_pool_bytes: 100", "retained_pool_bytes"),
            ("ingest_buffer:\n    buffer_modes: []", "buffer_modes"),
            ("ingest_buffer:\n    buffer_modes: [append, append]", "append"),
        ];
        for (server, needle) in cases {
            let err = load(server, &orders).unwrap_err();
            assert!(error_text(&err).contains(needle), "server={server:?} err={}", error_text(&err));
        }

        let err = load("", &append_table("ns.orders", "ingest_buffer:\n      shared_group: \"\"")).unwrap_err();
        assert!(err.to_string().contains("shared_group"), "{err}");
        let err = load("", &append_table("ns.orders", "ingest_buffer:\n      shared_group: \"   \"")).unwrap_err();
        assert!(err.to_string().contains("shared_group"), "{err}");
        let err = load(
            "",
            &append_table("ns.orders", "ingest_buffer:\n      enabled: true\n      table_max_retained_bytes: 0"),
        )
        .unwrap_err();
        assert!(err.to_string().contains("table_max_retained_bytes"), "{err}");
    }

    #[test]
    fn unknown_fields_and_policies_are_rejected() {
        let err = load("ingest_buffer:\n    shared_group: telemetry", &append_table("ns.orders", "")).unwrap_err();
        assert!(error_text(&err).contains("shared_group"), "{}", error_text(&err));

        let err = load("", &append_table("ns.orders", "ingest_buffer:\n      decode_pool_bytes: 10")).unwrap_err();
        assert!(error_text(&err).contains("decode_pool_bytes"), "{}", error_text(&err));

        let err = load("", &append_table("ns.orders", "ingest_buffer:\n      on_duplicate: reject_row")).unwrap_err();
        assert!(
            error_text(&err).contains("reject_row") || error_text(&err).contains("on_duplicate"),
            "{}",
            error_text(&err)
        );

        let err = load("", &append_table("ns.orders", "ingest_buffer:\n      buffer_modes: [sideways]")).unwrap_err();
        assert!(
            error_text(&err).contains("sideways") || error_text(&err).contains("buffer_modes"),
            "{}",
            error_text(&err)
        );

        let cfg = load(
            "",
            &append_table(
                "ns.orders",
                "ingest_buffer:\n      enabled: true\n      on_duplicate: reject_conflicting_values\n      buffer_modes: [merge_on_write, append]",
            ),
        )
        .unwrap();
        let table = &plan_of(&cfg).tables["ns.orders"];
        assert_eq!(table.on_duplicate, OnDuplicate::RejectConflictingValues);
        assert_eq!(table.buffer_modes, vec![WriteMode::MergeOnWrite, WriteMode::Append]);
    }

    #[test]
    fn duplicate_policies_parse() {
        for (name, policy) in [
            ("reject_request", OnDuplicate::RejectRequest),
            ("reject_conflicting_values", OnDuplicate::RejectConflictingValues),
            ("first_wins", OnDuplicate::FirstWins),
            ("last_wins", OnDuplicate::LastWins),
        ] {
            let cfg = load("", &append_table("ns.orders", &format!("ingest_buffer:\n      on_duplicate: {name}"))).unwrap();
            assert_eq!(plan_of(&cfg).tables["ns.orders"].on_duplicate, policy, "{name}");
        }
    }
}
