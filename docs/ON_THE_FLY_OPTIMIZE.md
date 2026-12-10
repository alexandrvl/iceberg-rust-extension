# On-the-fly table optimization — implementation plan

**Status:** Phases A–D, F, and G are implemented (`compact_data_files` grouping + page index, `TableHealth` /
`FlightRing`, writer loop, layout-scan rewrite, auto-index with shadow/promote/disable, health cache
and inspect-outside-lock, expire/orphan timer, partition-binned compact, `rewrite_manifests`). Load-test
YAML keeps `auto_index: false`; `./run.sh --dynamic-indexes` is the dedicated soak.

Background rewrite of base-table files (and then indexes) driven by live request metrics
and lookup plans. Application clients never call it. The writer process does.

Read `docs/DESIGN.md` §0–1 and §4 before changing query, mutation, or commit logic.
This plan does not fork iceberg. Compaction stays on `Maintenance` + `TableCommitter`.

## 0. Goal

Keep `/write` and `/query` contracts unchanged, and stop write p50 from climbing as
MoR delete files accumulate.

Measured 5-minute query-scale soak (`load-test/reports/load_test_report_20261206_162019.md`):
110 MoR commits, **107 data files + 105 delete files**, write p50 **1.8s → 9.5s**,
query p50 0.86s. Trino `optimize` at the end collapsed files to 1, but that file has
**no Parquet offset index**, which sets `LookupStats::layout_scan` and makes a 1-key
lookup no cheaper than a scan (`DESIGN.md` §5.3).

The optimizer must:

1. Compact **during ingest**, in small groups, on the **writer only**.
2. Remap synced indexes in the same `replace` commit (existing `compact_data_files`).
3. Write Parquet **with page / offset indexes** so point reads stay cheaper than a scan.
4. Never sit on the request path and never require a client `OPTIMIZE` call.
5. Optionally **auto-create** an equality index from predicate history, only after an
   in-flight cost estimate says it beats a scan, and **disable it** (planner + writers)
   if a later window shows a regression. Clients still do not call `CREATE INDEX`.

## 1. Client contract (opaque to apps, visible to ops)

| Audience | Contract |
|---|---|
| App `/write` and `/query` | Same JSON. Same rows as a plain scan of the new snapshot. No new fields, flags, or routes. |
| Query replicas | Do not compact. They load the writer's next snapshot. One-snapshot lag is normal. |
| Other engines (Trino) | Next query uses the new snapshot. They never call this optimizer. |
| Operators | Config + tracing. Optional admin-only status later. Not on the app API in v1. |

Physical effects clients may notice without a protocol change:

- A short extra wait on `/write` while the per-table mutex is held for one file group.
- A 409 only if **another process** writes the same table (second writer pod, Trino `optimize`).
  The in-process mutex already serializes our writer.

Do **not** compact inside `write_rows`. Do **not** add `optimize` on the write body.
Do **not** wait for compact before returning 200.

## 2. Non-goals (this plan)

- Partition-spec evolution, z-order / Hilbert, Spark `rewrite_data_files`.
- Auto-index of range / `LIKE` / join predicates (this crate only indexes equality / `IN`).
- Dropping a disabled auto-index on a timer (disable is enough in v1; `drop_index` is manual).
- Expire / orphan on the 5s ingest loop (slower timer, later).
- Compaction on `iceberg-rest-query` replicas.
- Multi-writer K8s (still one commit lane per table; see horizontal-scale notes).
- Changing MoR rebase / duplicate-PK-on-409 behaviour.
- Prometheus in v1 (tracing + in-memory snapshots are enough to prove the loop).

## 3. Architecture

```text
  POST /write  POST /query          (unchanged JSON)
        |            |
        v            v
  record FlightSample (lock-free ring, per table)
        |
        |  (not on the request path)
        v
  Optimizer (writer process only)
        |  every interval_ms, per exposed table
        |  TableHealth from current snapshot (cheap)
        |  FlightWindow from the ring
        v
  Policy: skip | compact_data | compact_index | rewrite_layout
        |       | shadow-create index | promote | disable auto-index
        v
  acquire TableWriteLocks for that table
  Maintenance::compact_data_files (max_files_per_pass)
  or IndexManager::create_index / set IndexUse
  remap synced indexes in the same commit
  never re-apply a commit that may have landed
        |
        v
  next window: delete_files / write p50 / LookupStats / index cost vs scan
```

Reuse `IndexCompactor` in `src/server/state.rs`: one background job per table, `again`
flag, no second spawn. Extend it to **data** compaction, not only fat index buckets.

Query-scale: nginx already pins `/write` and `/indexes/refresh` to `iceberg-rest-server`.
Run the optimizer only there. Overlay sets `optimize.enabled: false` on query replicas
(or omit the task when the process has no write routes in practice — still disable it
explicitly so a mis-routed write cannot start compact on a replica).

## 4. Signals

Three inputs. Latency alone is not a trigger (queueing vs file growth vs 409s).

### 4.1 `TableHealth` (current snapshot, no extra object reads beyond `plan_files` / manifests)

From `table.scan().plan_files()` or the cached unfiltered plan when it matches
`current_snapshot_id`:

| Field | Use |
|---|---|
| `data_files`, `delete_files` | eligibility |
| `files_with_deletes` | primary compact trigger |
| `small_files` (size `< small_file_bytes`) | binpack when ≥ 2 |
| `dominant_file_share`, `dominant_has_offset_index` | `layout_scan` rewrite |
| index bucket file counts, `synced_snapshot_id` lag | existing index compact / refresh |

Cache health on `(table_uuid, snapshot_id)`. Invalidate on a successful compact or write.

### 4.2 `FlightSample` (already computed, mostly discarded)

On every `/query`, push the full `LookupStats` plus wall ms, **column**, key count, and
a small cap of actual keys (for off-path replay). On every `/write`, push
mode, rows, outcome (ok / 409), wall ms, `index_entries`. SQL (`IndexedSession`) records
the same for equality / `IN` filters that `keys_from_filter` already understands.

HTTP JSON for `/query` keeps the original `stats` keys and adds lookup stage fields
(`plan_us`, `index_us`, `point_read_us`, `data_scan_us`, …). Optimizer counters stay
off that JSON. `GET /metrics` (and `GET /v1/metrics`) exposes the same stages as
Prometheus histograms and counters (`iceberg_index_*`, seconds, `table` label).

Rolling window (30–60s or last N samples):

| Feature | Maps to |
|---|---|
| write p50 slope | compact_data priority |
| `deleted_rows` / `stale_pointers` per lookup | delete debt |
| `layout_scan` rate | rewrite that dominant file with a page index |
| `scan_routed_files` | binpack / sort later (v1: treat as weak compact_data) |
| `catchup_files` | **refresh**, do not compact first |
| `index_us` high + fat buckets | existing `compact_index` |
| 409 rate | **back off** (do not compact harder) |
| equality column with `used_index=false` and high `data_scan_us` | auto-index **candidate** |
| active auto-index: `index_us+point_read_us` vs scan estimate, write p50 | **disable** |

### 4.3 Policy (v1: thresholds, not ML)

```text
eligible if any:
  files_with_deletes >= min_files_with_deletes     # default 8
  delete_files      >= min_delete_files            # default 8
  small_files >= 2 and each < small_file_bytes     # default 32 MiB
  layout_scan_rate  >= layout_scan_rate            # default 0.05
  cached index bucket files > INDEX_BUCKET_FILE_LIMIT   # already implemented

skip if:
  optimize.enabled == false
  a job is already running for this table (set again)
  409s in the window > backoff threshold
  last compact was < cooldown_ms ago and health did not worsen
  catchup_files dominate (index lag: refresh path, not data rewrite)

priority (log only in v1; single action per tick):
  layout_scan rewrite > compact_data (deletes) > compact_index > small-file binpack
```

Cap every data rewrite at `max_files_per_pass` (default **8**). Today's
`compact_data_once` selects **every** file that has deletes in **one** `replace`.
After a 5-minute soak that is ~107 files and will 409 every in-flight group.

## 5. Phases

Implement in order. Each phase is mergeable and tested. Do not skip the oracle
(`indexed lookup == TableScan`) on v2 and v3.

### Phase A — Observe (no behaviour change)

**Why.** Prove on a soak that write p50 slope tracks `delete_files`, and that
`layout_scan` is rare until a foreign `optimize`.

| Change | Where |
|---|---|
| `TableHealth` snapshot | `src/maintenance.rs` or new `src/optimize/health.rs` |
| `FlightRing` (per-table, fixed cap, lock-free or `Mutex<VecDeque>`) | `src/server/metrics.rs` |
| Record samples | `handlers/write.rs`, `handlers/query.rs` after success / mapped 409 |
| `tracing::info` every N writes: health + window p50 (ops only) | optimizer stub or write handler |
| Unit: ring wrap, per-table isolation | `src/server/metrics.rs` `#[cfg(test)]` |

No new HTTP fields. No compact.

**Done when:** a 5-minute soak log shows `delete_files` rising in step with write p50,
and query samples carry `deleted_rows` / `layout_scan`.

### Phase B — Grouped `compact_data_files`

**Why.** The controller cannot run until a pass is small enough to share the write mutex.

Extend `DataCompactionOptions`:

```rust
pub struct DataCompactionOptions {
    pub rewrite_files_with_deletes: bool,
    pub small_file_bytes: Option<u64>,
    /// Cap files rewritten in this commit. `None` = all eligible (today's behaviour).
    pub max_files: Option<usize>,
    /// Prefer files with the most attached deletes, then smallest.
    pub rewrite_order: RewriteOrder, // DeletesDesc | SizeAsc
}
```

Selection in `compact_data_once`:

1. Collect eligible tasks (deletes and/or small files) as today.
2. Sort by `rewrite_order`.
3. Take at most `max_files` (default `None` preserves current tests).
4. Drop a position-delete file only when **all** of its live data files are in this group
   (existing `applies_to` filter). If a v2 partition-scoped delete still applies to a
   file left behind, keep it.
5. Refuse split scan tasks (already implemented).
6. Write new files with **page-level Parquet statistics** (offset index). Today
   `write_data_files` uses `WriterProperties::builder().build()` with no page index —
   that is how a self-compact can recreate the `layout_scan` trap. Use the same page
   settings as `IndexEntryWriter` when `page_index` is on (`EnabledStatistics::Page`,
   bounded row-group rows). Add a `write_data_files_with` or a flag; do not change
   ingest writers in this phase unless tests show they also omit the offset index.

Keep pointer remap via `commit_with_indexes` (`IndexSync::At(current)`). Summary
property stays `ext.data.compaction=true`.

Commit rules (AGENTS.md):

- `assert-ref-snapshot-id` as today.
- On 409: reload, skip if this snapshot id already landed, else retry the **plan**
  (do not reuse the failed attempt's files blindly; `max_attempts` already on
  `Maintenance`).
- Never apply a commit twice.

**Tests** (`tests/maintenance.rs`, copy `setup` / `check_all`):

| Test | Assert |
|---|---|
| `compact_data_files_respects_max_files` v2+v3 | N files with deletes, `max_files=2` → `files_removed==2`, remaining deletes still apply, `check_all` |
| `compact_data_files_keeps_shared_position_deletes` v2 | partition-scoped delete spanning rewritten + kept file is not dropped |
| `compact_data_files_writes_offset_index` | after compact, `file_has_offset_index` on a new file is true; lookup is not `layout_scan` |
| existing compact + remap tests | still pass with `max_files: None` |

**Done when:** clippy `-D warnings`, `cargo test --all-features --test maintenance`, and a
manual `max_files=8` compact of a 40-file MoR table leaves the other files live.

### Phase C — Optimizer loop on the writer

**Why.** Automatic, client-opaque execution of Phase B.

| Change | Where |
|---|---|
| `ServerSection.optimize: OptimizeSection` | `src/server/config.rs` (`deny_unknown_fields`) |
| Spawn loop in `AppState::connect` / `serve` | `src/server/mod.rs` or `state.rs` |
| In-process tests use `AppState::new` **without** the loop unless started explicitly | keep `tests/server.rs` deterministic |
| `schedule_data_compaction` next to `schedule_index_compaction` | `state.rs` |
| Acquire `write_locks` around `compact_data_files` | same mutex as MoR / MoW |
| Index compact stays as today (cached fat bucket after write) | do not duplicate |

Config (defaults in comments = load-test values; crate default **enabled: false** so
unit tests and a bare `config.example.yaml` do not rewrite tables):

```yaml
server:
  optimize:
    enabled: false          # true on iceberg-rest-server in load-test
    interval_ms: 5000
    cooldown_ms: 2000
    min_files_with_deletes: 8
    min_delete_files: 8
    max_files_per_pass: 8
    small_file_bytes: 33554432   # 32 MiB; omit / 0 = off
    layout_scan_rate: 0.05
    backoff_conflicts: 3         # 409s in the window → skip this tick
```

Start the loop only when `enabled`. Query-scale overlay: writer yaml `enabled: true`,
query replica yaml `enabled: false` (dedicated snippet or env).

Trigger on interval **and** after a successful write (cheap health from cache; if
eligible, `begin()` the same single-flight job). Interval covers idle tables that
crossed the threshold on the last write of a quiet period.

Conflict with group commit: the lock is held for the compact pass. Linger coalescing
can still queue; the next group waits. That is the intended trade (a 1–3s compact
vs a 10s p50).

**Tests** (`tests/server.rs`, MemoryCatalog):

| Test | Assert |
|---|---|
| `optimizer_compacts_mor_deletes_in_groups` v2+v3 | many tiny MoR updates, optimizer on, after N ticks delete_files drop, lookup == scan |
| `optimizer_does_not_start_a_second_job` | HoldCommitter on `ext.data.compaction`, second write sets `again`, `started==1` |
| `optimizer_holds_write_mutex` | a `/write` started during compact returns after compact commit, one snapshot chain |
| `optimizer_skipped_when_disabled` | enabled false, delete files remain |
| `concurrent_mor_and_optimizer_matches_scan` | same shape as `merge_on_read_share_one_snapshot_when_linger_is_set`: concurrent MoR + optimizer, oracle scan |

Do not sleep-loop in tests: drive `Optimizer::tick(ident)` directly, or use the
HoldCommitter gate. Isolation: `TempDir` in `Env`.

**Done when:** those tests pass; `/query` and `/write` JSON schemas unchanged.

### Phase D — `layout_scan` rewrite

**Why.** A foreign Trino `optimize` (or a compact that forgot the page index) disables
point reads. Adaptive routing already falls back; this restores the index path.

Eligibility: `TableHealth.dominant_file_share >= 0.9` and `!dominant_has_offset_index`,
or `layout_scan_rate` over the threshold.

Action: rewrite **that one file** (and its deletes) with page-index Parquet, remap
indexes. `max_files=1`.

**Tests:**

| Test | Assert |
|---|---|
| `layout_scan_rewrite_restores_point_read` v2+v3 | write one large file with `EnabledStatistics::None` (same as Trino), lookup `layout_scan==true`, tick optimizer, lookup `layout_scan==false`, `used_index==true`, rows == scan |

If constructing a no-page-index file in MemoryCatalog is awkward, reuse the e2e
fixture pattern only as a follow-up; the unit test can write via `WriterProperties`
directly (see `tests/index_core.rs` `routing_without_offset_index_keeps_point_read`).

**Done when:** after rewrite, a 1-key lookup is not `layout_scan` and bytes < full file.

### Phase F — Auto-index from predicate history, with in-flight disable

**Why.** Compaction fixes file/delete debt on columns that **already** have an index.
The load-test `/query` is `interval_id`; MoR needs `surrogate_key`. A third equality
column that is queried often still **scans**. Azure SQL / Dexter / HypoPG all do the
same loop: collect predicates → estimate → create → **verify → revert**. Iceberg has
no HypoPG (no planner cost for a missing index table), so the estimate uses this
crate's existing byte model (`should_scan`, `layout_scan`, key-column manifest bounds).

HTTP `/query` is already `column` + equality keys. That **is** the predicate history
for the server. `IndexedSession` adds SQL `col = lit` / `IN` / `OR` via
`keys_from_filter`. Range, `LIKE`, and joins are not indexable here — ignore them.

This phase ships **after** A–C. Do not auto-create while write p50 is still climbing
from delete files; compact first.

#### F.1 Lifecycle (not drop)

Add fields to `IndexDefinition` with serde defaults so v1/v2 JSON still loads:

```rust
/// How the planner and writers treat this index. Missing field → Active.
#[serde(default)]
pub use_state: IndexUse, // Active | Shadow | Disabled

/// Missing field → User (never auto-disabled).
#[serde(default)]
pub origin: IndexOrigin, // User | Auto
```

| State | Planner (`find_index_for_column` / `plan_lookup` / `choose_index`) | Writers (`index_from_tap` / `index_new_files_all`) | Index table |
|---|---|---|---|
| `Active` | used | maintained | live |
| `Shadow` | **ignored** (`def: None`) | maintained | live, synced |
| `Disabled` | ignored | **skipped** | kept for re-enable |

Disable is a **property-only** commit on the base table (`update_table_properties`),
not a rewrite and not `drop_index`. Query replicas pick it up on the next metadata
load. Re-enable is the same commit with `Shadow` or `Active`.

**Protected:** any index on `tables.*.primary_key` (MoR/MoW) is `User` and is never
auto-disabled. A missing PK index is never auto-created as `Shadow` either — MoR
already errors `index_required`; creating it is an operator action.

`IndexManager::drop_index` stays manual. Auto-index names: `auto_<column>` so they
cannot collide with `idx_*` user names without an explicit check.

#### F.2 In-flight estimate (before any `create_index`)

Do **not** run a second lookup on the request path. The optimizer tick uses the
ring's last keys and the cached snapshot plan.

`IndexCostEstimate` (new, `index-core`, unit-tested):

```text
scan_bytes     = sum of key-column chunk bytes of files whose min/max overlap any key
                 (same bounds already loaded lazily for catch-up)
index_bytes    = estimated_index_table_bytes / buckets
                 + point_read_pages for (assume 1 hit/key in each overlapping file)
                 estimated_index_table_bytes ≈ live_rows * (avg_key + dict(path) + 16)
layout_scan    = dominant file ≥ 90% bytes and no offset index  →  DO NOT CREATE
selectivity    = estimated_hits / live_rows
write_tax      = 1 extra IndexEntryWriter on every later commit
                 (shared 64 MiB budget, index_ring_depth default 4)
```

Create only if **all** hold:

| Gate | Default |
|---|---|
| column indexable (`schema::check_indexable`) | required |
| no index already on that column | required |
| auto-indexes on the table `< max_auto_indexes` | 2 (PK + covering already exist in the soak) |
| query count on this column in the window ≥ `min_query_samples` | 32 |
| median keys per query ≤ `UNION_MAX_POINTERS` | 4096 |
| `selectivity` < `max_selectivity` | 0.10 (else scan is the right path, `DESIGN.md` §5.4) |
| `index_bytes + margin < scan_bytes` | margin = `DEFAULT_ROUTE_MARGIN_BYTES` (1 MiB) |
| not `layout_scan` | run Phase D first |
| write p50 slope not rising / 409s below backoff | compact-first |
| `commits_last_minute` below cap | do not build during a write storm |

This is HypoPG for this crate: **footer + bounds**, no extra table. Wrong estimates
are caught in shadow (F.3), not by slowing `/query`.

#### F.3 Shadow, promote, disable

```text
candidate (estimate pass)
    │  create_index on writer, IndexUse::Shadow, origin Auto
    │  (full build; holds write mutex; same as today's create)
    v
shadow window (default 32 replayed queries or 60s)
    │  optimizer tick: lookup WITH def and WITHOUT def, off the request path
    │  oracle: both row sets == TableScan
    │  keep if p50(index path) * promote_factor < p50(scan path)
    │          AND write p50 did not rise more than write_regress_pct
    v
Active  ──window worse──►  Disabled
    ▲                         │
    └── estimate good again ──┘   (re-enter Shadow, do not jump to Active)
```

**Promote factor** default 0.8 (index must be ≥20% faster on the replayed sample).
**Write regress** default 15% p50 vs the window **before** create.

Disable triggers (any, two consecutive windows to avoid flap):

1. Read: `index_us + point_read_us` p50 > scan-path p50 on replay, or
   `layout_scan` / `scan_routed_files == all files` on > half the samples
   (index paid for, then routed to scan).
2. Write: write p50 up > `write_regress_pct` vs pre-create baseline, with
   `index_entries` attributed to this index (compare commits before/after).
3. Catch-up: `catchup_files` stuck (shadow index never synced) → disable rather
   than leave writers paying for a lagging table.

Hysteresis: after disable, `cooldown_ms` (default 10 min) before a new estimate
can re-enter Shadow. Do not thrash create/build.

Shadow dual-lookup is **only** on the writer optimizer task, replaying keys stored
in the ring (cap keys per sample, e.g. 64). Query replicas never dual-execute.

#### F.4 Writers must honor `IndexUse`

`commit_with_indexes` / `index_from_tap` / `index_new_files_all` skip `Disabled`.
They **include** `Shadow` (must stay synced or promote is a lie).
`list_indexes` used by the HTTP GET stays listing all states so ops can see them;
the JSON may add `use_state` later (not required for v1 client opacity — that
route is already operator-facing with a read token).

Budget: skip disabled writers **before** splitting `INDEX_WRITE_BUFFER_BYTES`, so
a disabled auto-index does not steal the 64 MiB.

#### F.5 Config (added to `OptimizeSection`)

```yaml
server:
  optimize:
    auto_index: false              # off until A–C are proven
    max_auto_indexes: 2
    min_query_samples: 32
    max_selectivity: 0.10
    shadow_samples: 32
    promote_factor: 0.8
    write_regress_pct: 15
    disable_windows: 2
    auto_index_cooldown_ms: 600000
```

Load-test: leave `auto_index: false` on the default soaks (PK + covering already
exist). `./run.sh --dynamic-indexes` skips covering `idx_interval_id`, sets
`ICEBERG_AUTO_INDEX` on the writer, and asserts `auto_interval_id` appears from
`/query` history. PK `idx_surrogate_key` is still created (`index_required`).
A later soak can force `layout_scan` and assert disable.

#### F.6 Tests

`tests/index_core.rs` / `tests/sql.rs` / `tests/server.rs` / `tests/mutate.rs`
as appropriate. Oracle always: lookup == scan. v2 and v3 when deletes matter.

| Test | Assert |
|---|---|
| `cost_estimate_skips_layout_scan` | dominant file, no offset index → do not recommend |
| `cost_estimate_skips_low_selectivity` | IN-list covering >10% of rows → do not recommend |
| `cost_estimate_beats_overlapping_bounds` | high-cardinality column, bounds overlap all files, 1 key → recommend |
| `serde_index_use_default_active` | v1 JSON loads `Active` + `User` |
| `shadow_index_not_used_by_lookup` | `get_by_keys` with listed indexes still scans; `used_index==false` |
| `shadow_index_is_maintained` | MoR write while Shadow; refresh not needed; pointers exist for the new file |
| `disabled_index_skipped_by_writers` | write with Disabled auto-index does not add index files; write with only PK still indexes PK |
| `promote_then_lookup_uses_index` | after promote, `used_index==true`, rows == scan |
| `disable_when_index_path_slower` | inject scan-routing on all files; two windows → `Disabled`; next lookup scans |
| `pk_index_never_auto_disabled` | optimizer tick cannot set PK index to Disabled |
| `auto_index_from_query_history` (server) | many `/query` on unindexed `email`; tick create Shadow then promote; query p50 uses index |
| `sql_plan_ignores_disabled` | `IndexedTableProvider` does not claim `Exact` for a Disabled index |
| `concurrent_create_and_mor_matches_scan` | create during MoR; oracle |

#### F.7 Done when

- Unindexed equality queries in a server test get an `auto_*` index without a client
  `CREATE INDEX`, then match scan.
- A forced regression disables it; `/query` JSON unchanged; PK index stays Active.
- Write path with a Disabled auto-index does not open an `IndexEntryWriter` for it.
- Feature matrix: `index-core` still builds (lifecycle on `IndexDefinition`).

### Phase E — Load-test wiring and docs

| Change | Where |
|---|---|
| `optimize.enabled: true` on the writer | `load-test/config/iceberg-rest.yaml` |
| `optimize.enabled: false` on query replicas | `docker-compose.query-scale.yml` env or a second yaml |
| Docs | this file (status), `DESIGN.md` §4 + still-open, `REST_SERVICE_GUIDE.md` (ops paragraph, no new client route), `config.example.yaml`, `README.md` maintenance blurb |
| Load-test README | optimizer is on; do not expect 107 delete files at 5 minutes |

**Acceptance soak (same 5m, 4 workers, query-scale):**

| Metric | Current | Target |
|---|---|---|
| Integrity / indexes | PASS | PASS |
| Writer 409s | 0 | 0 (optimizer 409s retried internally, not returned to runner) |
| Write p50 over 300s | 1.8s → 9.5s | **flattens** after first compact (slope near 0 in the last 2 minutes) |
| Delete files at end | ~105 | **≪ 105** (order of `max_files_per_pass` leftover, not one per commit) |
| Query p50 | 0.86s | not worse than 0.86s × 1.2 |
| `layout_scan` | 0 during soak | still 0 |
| Throughput | 886 rows/s | within ~10% (compact steals the mutex) |

The load-test runner does not call Trino `EXECUTE optimize`. Writer `server.optimize`
is the compact. A foreign Trino rewrite is still a `layout_scan` source; Phase D
rewrites the page index if that happens outside this test.

## 6. File map

| Path | Role |
|---|---|
| `src/maintenance.rs` | `max_files`, rewrite order, page-index output |
| `src/mutate.rs` | `write_data_files` page-index option (compaction only) |
| `src/optimize.rs` (new) or `src/server/optimize.rs` | health, policy, tick; `index-core` can own health+policy if tests need it without `server` |
| `src/optimize/cost.rs` (new) | `IndexCostEstimate` from plan + bounds + `should_scan` math |
| `src/registry.rs` | `IndexUse`, `IndexOrigin`; `find_index_for_column` skips Shadow/Disabled |
| `src/mutate.rs` / `src/manager.rs` | writers skip `Disabled`; include `Shadow` |
| `src/sql.rs` | `plan_lookup` / `supports_filters_pushdown` ignore non-Active |
| `src/server/metrics.rs` (new) | `FlightRing` including `(column, keys)` cap for replay |
| `src/server/state.rs` | single-flight job, spawn, write-lock |
| `src/server/config.rs` | `OptimizeSection` |
| `src/server/handlers/{write,query}.rs` | record samples only |
| `src/lib.rs` | re-export new options if public |
| `tests/maintenance.rs` | Phase B |
| `tests/server.rs` | Phase C–D, F server |
| `tests/index_core.rs` | cost estimate, serde, shadow/disable lookup |
| `tests/sql.rs` | Disabled index is not `Exact` |
| `tests/mutate.rs` | only if `write_data_files` signature affects MoR (prefer not) |
| `docs/DESIGN.md` | §4 + still-open |
| `docs/REST_SERVICE_GUIDE.md` | ops, config |
| `config.example.yaml` / `load-test/config/iceberg-rest.yaml` | knobs |
| `load-test/docker-compose.query-scale.yml` | query replicas `enabled: false` |

Feature gate: optimizer HTTP loop is `#[cfg(feature = "server")]`. Grouped compact
options live in `index-core` so `Maintenance` stays usable without the server.

## 7. Correctness rules (do not violate)

1. Indexed lookup after every compact == filtered `TableScan` of the same snapshot.
   Cover v2 and v3.
2. No tombstones. Dead pointers drop at read; `compact_index` purges them.
3. Never apply a commit twice. Check `main` for the snapshot id before re-planning.
4. Compaction is `replace` + `assert-ref-snapshot-id`. Overlap with a concurrent
   rewrite still re-plans (existing mutate retry).
5. Query replicas do not compact and do not `create_index`.
6. Do not compact when the index is lagging (`catchup_files` / `synced_snapshot_id`
   != current) until `refresh` — otherwise remap uses `IndexSync::At(current)` and
   can skip catch-up files. If a compact must run, refresh first (writer route
   already exists; optimizer may call `IndexManager::refresh` internally, not via HTTP).
7. Sandbox: `mp-env.sh` + `CARGO_TARGET_DIR=~/target/iceberg-index-ext`.
8. `cargo fmt`, clippy `-D warnings`, `cargo test --all-features`, then
   `--no-default-features --features index-core` and `--features server`.
9. Auto-index never dual-executes on `/query`. Disable is a property update, not a
   drop. PK / `origin=User` indexes are never auto-disabled. Shadow indexes stay
   maintained until Disabled. Lookup with Active, Shadow, or Disabled still matches
   a scan of the same snapshot.

## 8. Implementation order for the first PR

Smallest useful merge: **Phase B only** (grouped compact + page-index output + tests).
The server still does not auto-run it.

Second PR: **Phase A + C** (metrics + loop + load-test yaml).

Third PR: **Phase D** (layout rewrite) if soaks still show `layout_scan` after
self-compact. If Phase B's page-index output is correct, D is only for **foreign**
optimizers.

Fourth PR: **Phase F** (auto-index + shadow + disable). Depends on the FlightRing
from A/C. Keep `auto_index: false` in the default soak; use `./run.sh --dynamic-indexes`.

Do not combine B+C+D in one PR: grouped selection is the behaviour risk;
the loop is the product risk. Do not combine F with C: a bad auto-index
multiplies write amplification on the same commit lane compact is trying to save.

## 8a. Phase G — inspect outside the lock, expire timer, partition compact, rewrite manifests

| Change | Where |
|---|---|
| `TableHealthCache` on `(uuid, snapshot_id)` | `src/optimize/mod.rs` |
| `optimize_once` inspects then acquires the write lock only for CompactData / RewriteManifests / auto-index | `src/server/state.rs` |
| `expire_interval_ms` timer: `expire_snapshots` then `remove_orphan_files` on local storage | `expire_once`, `ICEBERG_EXPIRE=false` on query replicas |
| Compact `max_files` keeps one partition | `keep_one_partition` in `maintenance.rs` |
| `rewrite_manifests` when manifest list > 30, cold `plan_us` p50 high, `plan_cached` rate < 0.5 | `OptimizeAction::RewriteManifests` |

Skip ticks must not wait on an in-flight `/write`. Compact still holds the mutex (`optimizer_holds_write_mutex`). Orphan listing stays `LocalFileLister` only (S3 has no iceberg 0.11 list API).

## 9. Later (future enhancements)

- Sort order optimization from predicate columns (`compute_sort_order_stats` / overlap depth).
- Auto `drop_index` of Disabled auto-indexes after an extended idle period (e.g. 90-day retention).
- Dynamic covering `INCLUDE` columns inferred from frequent `/query` `select` projections.
- Composite / multi-column secondary indexes.
- Dedicated admin endpoint `GET /v1/tables/{ns}/{table}/optimize` (exposing real-time health and last optimization action, protected by admin bearer token).

*(Note: Prometheus histograms on `GET /metrics` and partition-binned compaction passes via `keep_one_partition` were delivered in Phases A/C and G).*
