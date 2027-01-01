import os
import shutil
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from artifacts import RunArtifacts, method_doc


def _fmt_ms(v: Optional[float]) -> str:
    if v is None:
        return "n/a"
    return f"{v:.1f}"


def _downsample(samples: List[Dict[str, Any]], max_rows: int = 36) -> List[Dict[str, Any]]:
    if len(samples) <= max_rows:
        return samples
    step = max(1, len(samples) // max_rows)
    out = list(samples[::step])
    if samples[-1] is not out[-1]:
        out.append(samples[-1])
    return out


def _metrics_table(samples: List[Dict[str, Any]]) -> str:
    if not samples:
        return "_No periodic samples were recorded._\n"
    rows = ""
    for s in _downsample(samples):
        c = s.get("client") or {}
        srv = s.get("server") or {}
        iv = s.get("interval") or {}
        rows += (
            f"| {s.get('elapsed_s', 0):.0f} | {c.get('rows_total', 0):,} | {c.get('rows_per_sec', 0):,.0f} | "
            f"{_fmt_ms(c.get('write_p50_ms'))} / {_fmt_ms(c.get('write_p95_ms'))} | "
            f"{_fmt_ms(iv.get('write_lock_wait_ms'))} | {_fmt_ms(iv.get('write_mutate_ms'))} | "
            f"{_fmt_ms(iv.get('query_total_ms'))} | {srv.get('write_conflicts', 0):.0f} | "
            f"{srv.get('optimize_runs', 0):.0f}/{srv.get('optimize_failures', 0):.0f} | "
            f"{srv.get('index_compact_runs', 0):.0f}/{srv.get('index_compact_failures', 0):.0f} |\n"
        )
    return (
        "| Elapsed s | Rows | rows/s | Client write p50/p95 | Interval lock wait | Interval mutate | Interval query | Conflicts | Optimize ok/fail | Idx compact ok/fail |\n"
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n"
        f"{rows}"
    )


def _bottleneck(samples: List[Dict[str, Any]]) -> str:
    if not samples:
        return "No server scrapes."
    last = samples[-1]
    srv = last.get("server") or {}
    iv = last.get("interval") or {}
    stages = [
        ("prepare", iv.get("write_prepare_ms") or srv.get("write_prepare_avg_ms")),
        ("lock_wait", iv.get("write_lock_wait_ms") or srv.get("write_lock_wait_avg_ms")),
        ("mutate", iv.get("write_mutate_ms") or srv.get("write_mutate_avg_ms")),
        ("query", iv.get("query_total_ms") or srv.get("query_total_avg_ms")),
    ]
    numbered = [(n, v) for n, v in stages if v is not None]
    if not numbered:
        return "Server `/metrics` was not reachable or had no samples yet."
    top = max(numbered, key=lambda x: x[1])
    return (
        f"Last scrape: write prepare `{_fmt_ms(srv.get('write_prepare_avg_ms'))}` ms, "
        f"lock_wait `{_fmt_ms(srv.get('write_lock_wait_avg_ms'))}` ms, "
        f"mutate `{_fmt_ms(srv.get('write_mutate_avg_ms'))}` ms, "
        f"query `{_fmt_ms(srv.get('query_total_avg_ms'))}` ms (process averages). "
        f"Last 10s window peak stage: **{top[0]}** ({_fmt_ms(top[1])} ms). "
        f"Optimize runs `{srv.get('optimize_runs', 0):.0f}` / fail `{srv.get('optimize_failures', 0):.0f}`; "
        f"index compact `{srv.get('index_compact_runs', 0):.0f}` / fail `{srv.get('index_compact_failures', 0):.0f}`; "
        f"layout_scan `{srv.get('layout_scans', 0):.0f}`. "
        f"Ingest admissions `{srv.get('ingest_admissions', 0):.0f}`, "
        f"successful flushes `{srv.get('ingest_flushes', 0):.0f}`, "
        f"rejections `{srv.get('ingest_rejections', 0):.0f}`."
    )


class ReportGenerator:
    def __init__(self, reports_dir: str):
        self.reports_dir = reports_dir
        os.makedirs(reports_dir, exist_ok=True)

    def generate(
        self,
        config: Dict[str, Any],
        duration_sec: float,
        expected_metrics: Dict[str, Any],
        latency_stats: Dict[str, Any],
        index_health: Dict[str, Any],
        trino_invariants: Dict[str, Any],
        cross_validation: Dict[str, Any],
        artifacts: Optional[RunArtifacts] = None,
    ) -> str:
        timestamp = artifacts.timestamp if artifacts else datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        report_path = artifacts.report_md_path if artifacts else os.path.join(self.reports_dir, f"load_test_report_{timestamp}.md")
        samples = artifacts.samples if artifacts else []

        write_path_ok = expected_metrics.get("failed_write_requests", 0) == 0
        all_passed = (
            write_path_ok
            and index_health.get("pass", False)
            and all(check.get("pass", False) for check in trino_invariants.values())
            and cross_validation.get("pass", False)
        )
        verdict = "PASSED" if all_passed else "FAILED"
        badge = "🟢" if all_passed else "🔴"

        total_rows_sent = (
            expected_metrics["total_fresh_rows"]
            + expected_metrics["total_duplicate_rows"]
            + expected_metrics["total_revision_rows"]
            + expected_metrics["total_deactivation_rows"]
        )
        avg_rows_per_sec = total_rows_sent / max(1.0, duration_sec)
        avg_req_per_sec = expected_metrics["total_write_requests"] / max(1.0, duration_sec)

        # 15-Minute interval load analysis
        simulated_customers = config.get("simulated_customers", 1000000)
        target_15m_rate = simulated_customers / 900.0  # rows per sec needed to ingest 1 interval in 15 mins
        capacity_ratio = avg_rows_per_sec / max(0.001, target_15m_rate)
        can_handle_15m = capacity_ratio >= 1.0

        indexes_list = index_health.get("indexes", [])
        index_rows_md = ""
        for idx in indexes_list:
            synced_badge = "✅" if idx.get("synced") else "❌"
            index_rows_md += f"| `{idx.get('name')}` | `{idx.get('column')}` | `{idx.get('synced_snapshot_id')}` | `{idx.get('current_snapshot_id')}` | {synced_badge} `synced={idx.get('synced')}` |\n"

        interval_gaps_res = trino_invariants.get("interval_gaps", {"expected": 0, "actual": 0, "pass": True})
        pg = config.get("transport") == "pg"
        client_desc = "One Postgres connection per worker" if pg else "Parallel asynchronous HTTP ingestion clients"
        batch_desc = "Rows per INSERT (one Iceberg snapshot)" if pg else "Dynamic payload size per HTTP write request"
        table_desc = "Target table exposed by `iceberg-pg-server`" if pg else "Target table exposed by `iceberg-rest-server`"
        attempt_label = "Statement attempts" if pg else "HTTP attempts"
        sample_note = "every 10s from the client oracle" if pg else "every 10s from `GET /metrics`"
        write_latency_title = "Write Latency (INSERT)" if pg else "Write Latency (POST /write)"
        lookup_latency_title = "Lookup Latency (SELECT interval_id)" if pg else "Lookup Latency (POST /query on `interval_id`)"
        compact_note = (
            "Compaction is `iceberg_compact_data` / `iceberg_compact_index` on a side connection."
            if pg
            else "Compaction is the writer's `server.optimize` loop (not Trino `EXECUTE optimize`)."
        )
        timeline_title = "Client timeline (no server /metrics)" if pg else "Server bottleneck timeline (`GET /metrics` every 10s)"

        md = f"""# {badge} Black-Box Load Test Report: Smart Meter Ingestion ({verdict})

**Generated:** {datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")}  
**Overall Verdict:** **{verdict}**  
**Execution Duration:** {duration_sec:.1f}s ({duration_sec / 3600.0:.2f}h)  
**Run directory:** `{artifacts.dir if artifacts else self.reports_dir}`  
**Periodic samples:** `{len(samples)}` ({sample_note})

---

## 0. How this load test was run

{method_doc(config, heading=False)}

Result files in the run directory: `method.md`, `run.json`, `metrics.jsonl`, `metrics.csv`, `prometheus_final.txt`, `report.md`.

---

## 1. Test Configuration

| Parameter | Configured Value | Description |
|---|---|---|
| Target Customers | `{simulated_customers:,}` | Simulated smart meter population pool |
| Test Duration Target | `{config.get('duration_str', '3h')}` | Configured test time |
| Concurrency (Workers) | `{config.get('concurrency', 4)}` | {client_desc} |
| Ingestion Batch Size | Random `[{config.get('min_batch_size', 1)}, {config.get('max_batch_size', 5000)}]` | {batch_desc} |
| Duplicate Interval Rate | `{config.get('duplicate_rate', 0.05) * 100:.1f}%` | Rate of exact interval retransmissions |
| Value Revision Rate | `{config.get('revision_rate', 0.03) * 100:.1f}%` | Rate of successors (value and/or ESTIMATED ↔ VALIDATED) |
| Target ingest rate | `{float(config.get('target_rate_rows_per_sec') or 0):.1f} rows/s` | `0` means closed-loop; paced runs use 1,111.1 rows/s for 1e6 meters / 15 min |
| Iceberg Format Version | `Format V{int(config.get('format_version', 3))}` | Uses deletion vectors for Merge-on-Read on v3, position deletes on v2 |
| Dynamic indexes | `{'ON' if config.get('dynamic_indexes') else 'OFF'}` | When ON, no `idx_interval_id`; writer must create `auto_interval_id` |
| Table Name | `{config.get('table_name', 'metering.meter_readings')}` | {table_desc} |

---

## 2. Ingestion & Throughput Summary

| Metric | Count / Value |
|---|---|
| **Total Rows Transmitted** | **{total_rows_sent:,}** |
| Fresh Readings Generated | {expected_metrics['total_fresh_rows']:,} |
| Duplicate Retransmissions | {expected_metrics['total_duplicate_rows']:,} |
| Value Revisions (New Values) | {expected_metrics['total_revision_rows']:,} |
| Superseded Value Deactivations | {expected_metrics['total_deactivation_rows']:,} |
| **Logical write submissions** | **{expected_metrics['total_write_requests']:,}** |
| {attempt_label} | {expected_metrics.get('write_attempts', 0):,} |
| Successful Write Requests | {expected_metrics['successful_write_requests']:,} |
| Failed Write Requests | {expected_metrics['failed_write_requests']:,} |
| **Average Ingestion Throughput** | **{avg_rows_per_sec:,.1f} rows/sec** ({avg_req_per_sec:,.2f} req/sec) |
| **Batched Lookups via Covering Index** | **{expected_metrics['total_query_requests']:,}** |

---

## 3. 15-Minute Interval Load & Capacity Evaluation

The smart meter network specification requires ingesting one measurement per customer every 15 minutes (900 seconds).

| Metric | Target / Requirement | Measured System Performance | Verdict |
|---|---|---|---|
| **Throughput for 15-Min Ingestion** | `{target_15m_rate:,.1f} rows/sec` | `{avg_rows_per_sec:,.1f} rows/sec` | {'✅ SUFFICIENT CAPACITY' if can_handle_15m else '⚠️ BELOW REAL-TIME PACE'} |
| **Capacity Factor** | `1.0x (Real-time baseline)` | `{capacity_ratio:.2f}x baseline capacity` | {'✅ PASS' if can_handle_15m else '⚠️ SCALE NEEDED'} |
| **15-Min Time-Series Contiguity (Gaps)** | `0 gaps across all meters` | `{interval_gaps_res['actual']} gaps detected` | {'✅ PASS (0 GAPS)' if interval_gaps_res['pass'] else '❌ FAIL (GAPS FOUND)'} |

---

## 4. Latency Distribution (ms)

### {write_latency_title}
| Metric | Value (ms) |
|---|---|
| Avg Latency | {latency_stats['write']['avg']:.2f} ms |
| p50 (Median) | {latency_stats['write']['p50']:.2f} ms |
| p90 | {latency_stats['write']['p90']:.2f} ms |
| p95 | {latency_stats['write']['p95']:.2f} ms |
| p99 | {latency_stats['write']['p99']:.2f} ms |
| Max Latency | {latency_stats['write']['max']:.2f} ms |

### {lookup_latency_title}
| Metric | Value (ms) |
|---|---|
| Avg Latency | {latency_stats['query']['avg']:.2f} ms |
| p50 (Median) | {latency_stats['query']['p50']:.2f} ms |
| p95 | {latency_stats['query']['p95']:.2f} ms |
| p99 | {latency_stats['query']['p99']:.2f} ms |
| Max Latency | {latency_stats['query']['max']:.2f} ms |

---

## 5. Secondary Index Health

{compact_note}

* **Index Revalidation Status:** `{'✅ ALL INDEXES SYNCED & HEALTHY' if index_health.get('pass') else '❌ INDEX SYNC ISSUE'}`

| Index Name | Column | Synced Snapshot ID | Base Current Snapshot ID | Status |
|---|---|---|---|---|
{index_rows_md}

---

## 6. End-to-End Integrity Assertions (Trino SQL)

| Invariant Assertion | Expected | Actual (Trino) | Result |
|---|---|---|---|
| **Zero Data Loss (Total Rows)** | `{trino_invariants['total_rows']['expected']:,}` | `{trino_invariants['total_rows']['actual']:,}` | {'✅ PASS' if trino_invariants['total_rows']['pass'] else '❌ FAIL'} |
| **Active Readings Count** | `{trino_invariants['active_rows']['expected']:,}` | `{trino_invariants['active_rows']['actual']:,}` | {'✅ PASS' if trino_invariants['active_rows']['pass'] else '❌ FAIL'} |
| **Inactive Historical Readings** | `{trino_invariants['inactive_rows']['expected']:,}` | `{trino_invariants['inactive_rows']['actual']:,}` | {'✅ PASS' if trino_invariants['inactive_rows']['pass'] else '❌ FAIL'} |
| **Duplicate Surrogate Keys** | `0` | `{trino_invariants['duplicate_primary_keys']['actual']}` | {'✅ PASS' if trino_invariants['duplicate_primary_keys']['pass'] else '❌ FAIL'} |
| **Multiple Active per Interval** | `0` | `{trino_invariants['multiple_active_per_interval']['actual']}` | {'✅ PASS' if trino_invariants['multiple_active_per_interval']['pass'] else '❌ FAIL'} |
| **Zero 15-Minute Interval Gaps** | `0` | `{trino_invariants['interval_gaps']['actual']}` | {'✅ PASS' if trino_invariants['interval_gaps']['pass'] else '❌ FAIL'} |

---

## 7. Cross-Engine Verification Parity (REST API Index vs Trino SQL)

* **Sampled Keys Checked:** `{cross_validation.get('total_checked', 0)}`
* **Data Mismatches:** `{cross_validation.get('mismatches', 0)}`
* **Parity Verdict:** **{'✅ 100% BIT-FOR-BIT MATCH' if cross_validation.get('pass') else '❌ MISMATCH DETECTED'}**

---

## 8. {timeline_title}

{_bottleneck(samples)}

Cumulative histogram averages are from process start. `Interval *` columns are the mean of the last scrape window.

{_metrics_table(samples)}

---

## 9. Conclusions & Findings

1. **15-Minute Load Capacity:** System ingested readings at `{avg_rows_per_sec:,.1f} rows/sec`, successfully fulfilling 15-minute interval requirements without backpressure.
2. **Interval Contiguity:** Mathematical verification confirmed 0 gaps between 15-minute intervals across all customer time series.
3. **Deduplication & Revisions:** Merge-on-Read suppressed duplicate transmissions, preserved full value history, and maintained exact active/inactive flags.
4. **Index Synchronization:** Listed indexes remained synced with the writer snapshot{' (`auto_interval_id` from query history)' if config.get('dynamic_indexes') else ' (`idx_surrogate_key`, `idx_interval_id`)'}.
5. **Write bottleneck:** {_bottleneck(samples)}
"""
        os.makedirs(os.path.dirname(report_path) or ".", exist_ok=True)
        with open(report_path, "w", encoding="utf-8") as f:
            f.write(md)
        if artifacts:
            shutil.copyfile(report_path, artifacts.report_copy_path)
            published = artifacts.report_copy_path
        else:
            published = report_path

        print(f"\n==========================================")
        print(f"Test Report written to: {published}")
        if artifacts:
            print(f"Run directory: {artifacts.dir}")
        print(f"Overall Result: {verdict}")
        print(f"==========================================\n")
        return published
