"""Result files for one soak: how it ran, periodic metrics, final Prometheus dump."""

from __future__ import annotations

import csv
import json
import os
from datetime import datetime, timezone
from typing import Any, Optional

CSV_COLUMNS = [
    "elapsed_s",
    "iso_time",
    "rows_total",
    "rows_per_sec",
    "write_ok",
    "write_err",
    "write_attempts",
    "query_ok",
    "client_write_p50_ms",
    "client_write_p95_ms",
    "client_write_p99_ms",
    "client_query_p50_ms",
    "srv_ok",
    "srv_write_prepare_avg_ms",
    "srv_write_lock_wait_avg_ms",
    "srv_write_mutate_avg_ms",
    "srv_write_total_avg_ms",
    "srv_query_total_avg_ms",
    "srv_query_plan_avg_ms",
    "srv_query_index_avg_ms",
    "srv_query_point_read_avg_ms",
    "srv_query_data_scan_avg_ms",
    "interval_write_prepare_ms",
    "interval_write_lock_wait_ms",
    "interval_write_mutate_ms",
    "interval_write_total_ms",
    "interval_query_total_ms",
    "write_conflicts",
    "write_errors",
    "layout_scans",
    "used_index",
    "catchup_files",
    "optimize_runs",
    "optimize_failures",
    "optimize_skips",
    "index_compact_runs",
    "index_compact_failures",
    "ingest_admissions",
    "ingest_flushes",
    "ingest_rejections",
]


def public_config(config: dict[str, Any]) -> dict[str, Any]:
    """Soak settings with tokens stripped."""
    skip = {"write_token", "read_token", "admin_token"}
    return {k: v for k, v in config.items() if k not in skip}


def method_doc(config: dict[str, Any], heading: bool = True) -> str:
    if config.get("transport") == "pg":
        return pg_method_doc(config, heading=heading)
    table = f"{config['table_ns']}.{config['table_name']}"
    rest = config["rest_url"]
    indexes = ", ".join(f"`{i.get('name')}` on `{i.get('column')}`" for i in config.get("indexes") or []) or "(none in YAML)"
    dynamic = "ON (skip covering indexes marked skip_if_dynamic; wait for auto_interval_id)" if config.get("dynamic_indexes") else "OFF (create YAML indexes, including covering interval_id)"
    title = "# How this load test was run\n\n" if heading else ""
    return f"""{title}Black-box HTTP soak against `iceberg-rest-server`. The runner never writes Iceberg files itself.

## Target

| Item | Value |
|---|---|
| REST base | `{rest}` |
| Table | `{table}` |
| Duration | `{config.get('duration_str')}` ({config.get('duration_sec'):.0f}s) |
| Workers | `{config.get('concurrency')}` |
| Batch size | random [{config.get('min_batch_size')}, {config.get('max_batch_size')}] |
| Customers | `{config.get('simulated_customers'):,}` |
| Duplicate rate | `{float(config.get('duplicate_rate', 0)) * 100:.1f}%` |
| Revision rate | `{float(config.get('revision_rate', 0)) * 100:.1f}%` |
| Target ingest rate | `{float(config.get('target_rate_rows_per_sec') or 0):.1f} rows/s` (0 = closed-loop) |
| Config id | `{config.get('config_id', 'stock')}` |
| Dynamic indexes | {dynamic} |
| YAML indexes | {indexes} |
| Spec file | `{config.get('config_path')}` |

## Traffic

1. Each worker builds a merge-on-read batch (`POST {rest}/v1/tables/{config['table_ns']}/{config['table_name']}/write`, `mode=merge_on_read`).
2. Fresh rows get a new `surrogate_key` (sha256 of eic, interval, type, value, status).
3. Exact duplicates reuse that key so MoR suppresses them.
4. A value or ESTIMATED↔VALIDATED change is a new surrogate key. The worker looks up `interval_id` with `POST .../query`, deactivates the previous key (`active=false`), then inserts the successor.
5. The writer table has `ingest_buffer.enabled: true` (private ring, `on_duplicate: reject_request`). A managed `409 conflict` or `429 buffer_full` is retried. `duplicate_key`, `binding_changed`, `commit_unknown`, and a lost response are not sent again. HTTP attempts are counted separately from logical writes.

## Metrics collection

Every 10 seconds the runner scrapes `GET {rest}/metrics` with a known bearer token (Prometheus text). Client latencies come from the in-process oracle. Each tick is appended to `metrics.jsonl` immediately so a crash still leaves a trail. `metrics.csv` is the same series for spreadsheets. `prometheus_final.txt` is the last raw scrape.

Server histograms are cumulative from process start. `interval_*` columns are the average of samples **since the previous scrape** (lock wait vs mutate vs query stages in that window).

## Verification (after the soak)

1. `POST .../indexes/refresh` on the writer.
2. List indexes and check they are synced (dynamic soak waits up to 600s for `auto_interval_id`).
3. One Trino statement (`sql/invariants.sql`) vs the accounting oracle: live rows, active/inactive, duplicate PKs, multiple-active intervals, 15-minute gaps. Expected counts are applied in Python.
4. Point-lookup parity: one REST `POST /query` and one Trino query over the sampled `interval_id` list.

Compaction during ingest is the writer's `server.optimize` loop. The runner does not run Trino `EXECUTE optimize`.
"""


def pg_method_doc(config: dict[str, Any], heading: bool = True) -> str:
    table = f"{config['table_ns']}.{config['table_name']}"
    indexes = ", ".join(f"`{i.get('name')}` on `{i.get('column')}`" for i in config.get("indexes") or []) or "(none in YAML)"
    title = "# How this load test was run\n\n" if heading else ""
    host = config.get("pg_host", "iceberg-pg-server")
    port = config.get("pg_port", 5432)
    database = config.get("pg_database", "ice")
    return f"""{title}Black-box Postgres soak against `iceberg-pg-server`. The runner never writes Iceberg files itself. This stack does not start `iceberg-rest-server`.

## Target

| Item | Value |
|---|---|
| Postgres | `{host}:{port}` database `{database}` |
| Table | `{table}` |
| Duration | `{config.get('duration_str')}` ({config.get('duration_sec'):.0f}s) |
| Workers | `{config.get('concurrency')}` (one connection each) |
| Batch size | random [{config.get('min_batch_size')}, {config.get('max_batch_size')}] rows, one `INSERT`; peers in the linger window share a snapshot |
| Customers | `{config.get('simulated_customers'):,}` |
| Duplicate rate | `{float(config.get('duplicate_rate', 0)) * 100:.1f}%` |
| Revision rate | `{float(config.get('revision_rate', 0)) * 100:.1f}%` |
| Maintenance | every `{config.get('maint_interval_sec', 60):.0f}s` (`iceberg_compact_data`, `iceberg_compact_index`, `iceberg_expire_snapshots`) |
| YAML indexes | {indexes} |
| Spec file | `{config.get('config_path')}` |

## Traffic

1. `ALTER TABLE` sets `ext.write-mode=merge_on_read` and `ext.primary-key=surrogate_key`.
2. `CREATE INDEX` builds the YAML indexes. The primary-key index is created before the first `INSERT`.
3. Each worker sends one multi-row `INSERT`. The server groups those that arrive in the linger window into one snapshot. A SQLSTATE `40001` conflict is retried. `23505`, `binding_changed`, `commit_unknown`, and a lost connection are not sent again.
4. A revision looks up `interval_id` with `SELECT ... WHERE interval_id IN (...)`, deactivates the previous surrogate key, then inserts the successor.
5. A side connection runs `iceberg_compact_data`, `iceberg_compact_index`, and `iceberg_expire_snapshots`. The server has no `/metrics` scrape.

## Verification (after the soak)

1. `REFRESH INDEX` for each YAML index.
2. `iceberg_indexes` must list those indexes with a synced snapshot.
3. One Trino statement (`sql/invariants.sql`) vs the accounting oracle.
4. Point-lookup parity: one `SELECT` on the read login and one Trino query over the sampled `interval_id` list.

The runner does not run Trino `EXECUTE optimize`.
"""


class RunArtifacts:
    def __init__(self, reports_dir: str, started_at: Optional[datetime] = None):
        self.started_at = started_at or datetime.now(timezone.utc)
        self.timestamp = self.started_at.strftime("%Y%m%d_%H%M%S")
        self.reports_dir = reports_dir
        self.dir = os.path.join(reports_dir, f"load_test_{self.timestamp}")
        os.makedirs(self.dir, exist_ok=True)
        self.metrics_jsonl_path = os.path.join(self.dir, "metrics.jsonl")
        self.metrics_csv_path = os.path.join(self.dir, "metrics.csv")
        self.run_json_path = os.path.join(self.dir, "run.json")
        self.method_md_path = os.path.join(self.dir, "method.md")
        self.prometheus_final_path = os.path.join(self.dir, "prometheus_final.txt")
        self.report_md_path = os.path.join(self.dir, "report.md")
        self.report_copy_path = os.path.join(reports_dir, f"load_test_report_{self.timestamp}.md")
        self.samples: list[dict[str, Any]] = []
        self._jsonl = open(self.metrics_jsonl_path, "a", encoding="utf-8")

    def write_manifest(self, config: dict[str, Any]) -> None:
        public = public_config(config)
        if config.get("transport") == "pg":
            method = {
                "kind": "black-box Postgres soak",
                "write": f"INSERT INTO {config['table_ns']}.{config['table_name']} (one statement, one snapshot)",
                "query": f"SELECT ... FROM {config['table_ns']}.{config['table_name']} WHERE interval_id IN (...)",
                "metrics": "client timings every 10s; iceberg-pg-server has no /metrics",
                "verification": [
                    "REFRESH INDEX",
                    "iceberg_indexes synced snapshot",
                    "Trino invariants vs oracle",
                    "Postgres vs Trino point-lookup samples",
                ],
            }
        else:
            method = {
                "kind": "black-box HTTP soak",
                "write": f"POST /v1/tables/{config['table_ns']}/{config['table_name']}/write mode=merge_on_read",
                "query": f"POST /v1/tables/{config['table_ns']}/{config['table_name']}/query column=interval_id",
                "metrics": "GET /metrics every 10s (Prometheus text, known bearer token)",
                "verification": [
                    "POST /indexes/refresh",
                    "GET /indexes synced",
                    "Trino invariants vs oracle",
                    "REST vs Trino point-lookup samples",
                ],
            }
        payload = {
            "started_at": self.started_at.isoformat(),
            "run_id": self.timestamp,
            "config": public,
            "method": method,
        }
        with open(self.run_json_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
            fh.write("\n")
        with open(self.method_md_path, "w", encoding="utf-8") as fh:
            fh.write(method_doc(config))

    def append_sample(self, sample: dict[str, Any]) -> None:
        stored = json.loads(json.dumps(sample))
        self.samples.append(stored)
        self._jsonl.write(json.dumps(stored, separators=(",", ":")) + "\n")
        self._jsonl.flush()

    def write_prometheus_final(self, text: str) -> None:
        with open(self.prometheus_final_path, "w", encoding="utf-8") as fh:
            fh.write(text)

    def write_csv(self) -> None:
        with open(self.metrics_csv_path, "w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS, extrasaction="ignore")
            writer.writeheader()
            for sample in self.samples:
                writer.writerow(_csv_row(sample))

    def finish_manifest(self, ended_at: datetime, duration_sec: float, verdict: str) -> None:
        try:
            with open(self.run_json_path, encoding="utf-8") as fh:
                payload = json.load(fh)
        except (OSError, json.JSONDecodeError):
            payload = {}
        payload["ended_at"] = ended_at.isoformat()
        payload["duration_sec"] = duration_sec
        payload["verdict"] = verdict
        payload["samples"] = len(self.samples)
        with open(self.run_json_path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
            fh.write("\n")

    def close(self) -> None:
        if not self._jsonl.closed:
            self._jsonl.close()


def _csv_row(sample: dict[str, Any]) -> dict[str, Any]:
    client = sample.get("client") or {}
    server = sample.get("server") or {}
    interval = sample.get("interval") or {}
    return {
        "elapsed_s": sample.get("elapsed_s"),
        "iso_time": sample.get("iso_time"),
        "rows_total": client.get("rows_total"),
        "rows_per_sec": client.get("rows_per_sec"),
        "write_ok": client.get("write_ok"),
        "write_err": client.get("write_err"),
        "write_attempts": client.get("write_attempts"),
        "query_ok": client.get("query_ok"),
        "client_write_p50_ms": client.get("write_p50_ms"),
        "client_write_p95_ms": client.get("write_p95_ms"),
        "client_write_p99_ms": client.get("write_p99_ms"),
        "client_query_p50_ms": client.get("query_p50_ms"),
        "srv_ok": server.get("ok"),
        "srv_write_prepare_avg_ms": server.get("write_prepare_avg_ms"),
        "srv_write_lock_wait_avg_ms": server.get("write_lock_wait_avg_ms"),
        "srv_write_mutate_avg_ms": server.get("write_mutate_avg_ms"),
        "srv_write_total_avg_ms": server.get("write_total_avg_ms"),
        "srv_query_total_avg_ms": server.get("query_total_avg_ms"),
        "srv_query_plan_avg_ms": server.get("query_plan_avg_ms"),
        "srv_query_index_avg_ms": server.get("query_index_avg_ms"),
        "srv_query_point_read_avg_ms": server.get("query_point_read_avg_ms"),
        "srv_query_data_scan_avg_ms": server.get("query_data_scan_avg_ms"),
        "interval_write_prepare_ms": interval.get("write_prepare_ms"),
        "interval_write_lock_wait_ms": interval.get("write_lock_wait_ms"),
        "interval_write_mutate_ms": interval.get("write_mutate_ms"),
        "interval_write_total_ms": interval.get("write_total_ms"),
        "interval_query_total_ms": interval.get("query_total_ms"),
        "write_conflicts": server.get("write_conflicts"),
        "write_errors": server.get("write_errors"),
        "layout_scans": server.get("layout_scans"),
        "used_index": server.get("used_index"),
        "catchup_files": server.get("catchup_files"),
        "optimize_runs": server.get("optimize_runs"),
        "optimize_failures": server.get("optimize_failures"),
        "optimize_skips": server.get("optimize_skips"),
        "index_compact_runs": server.get("index_compact_runs"),
        "index_compact_failures": server.get("index_compact_failures"),
        "ingest_admissions": server.get("ingest_admissions"),
        "ingest_flushes": server.get("ingest_flushes"),
        "ingest_rejections": server.get("ingest_rejections"),
    }
