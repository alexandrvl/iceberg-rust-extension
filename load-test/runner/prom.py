"""Parse Prometheus text from GET /metrics and turn it into per-table snapshots."""

from __future__ import annotations

from typing import Any, Optional

WRITE_STAGE = "iceberg_index_write_stage_duration_seconds"
QUERY_STAGE = "iceberg_index_query_stage_duration_seconds"
OPTIMIZE_STAGE = "iceberg_index_optimize_stage_duration_seconds"
INDEX_COMPACT = "iceberg_index_index_compact_duration_seconds"


def merge_prom_samples(base: dict[str, float], extra: dict[str, float]) -> dict[str, float]:
    """Add `extra` into `base`. Split processes export disjoint work, so summing is the union."""
    out = dict(base)
    for key, value in extra.items():
        out[key] = out.get(key, 0.0) + value
    return out


def parse_prom_samples(text: str) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        if " " not in line:
            continue
        metric, value = line.rsplit(" ", 1)
        try:
            out[metric] = float(value)
        except ValueError:
            continue
    return out


def _hist_key(family: str, suffix: str, table: str, stage: Optional[str] = None) -> str:
    if stage is None:
        return f'{family}_{suffix}{{table="{table}"}}'
    return f'{family}_{suffix}{{stage="{stage}",table="{table}"}}'


def hist_sum_count(samples: dict[str, float], family: str, table: str, stage: Optional[str] = None) -> tuple[float, float]:
    return (
        samples.get(_hist_key(family, "sum", table, stage), 0.0),
        samples.get(_hist_key(family, "count", table, stage), 0.0),
    )


def hist_avg_ms(samples: dict[str, float], family: str, table: str, stage: Optional[str] = None) -> Optional[float]:
    total, count = hist_sum_count(samples, family, table, stage)
    if count <= 0:
        return None
    return (total / count) * 1000.0


def counter(samples: dict[str, float], name: str, table: str) -> float:
    return samples.get(f'{name}{{table="{table}"}}', 0.0)


def _labels(metric: str) -> dict[str, str]:
    start = metric.find("{")
    if start < 0 or not metric.endswith("}"):
        return {}
    out: dict[str, str] = {}
    for part in metric[start + 1 : -1].split(","):
        key, _, value = part.partition("=")
        out[key] = value.strip().strip('"')
    return out


def labeled_sum(samples: dict[str, float], name: str, **need: str) -> float:
    """Sum series of `name` whose labels contain every required pair."""
    prefix = name + "{"
    total = 0.0
    for metric, value in samples.items():
        if not metric.startswith(prefix):
            continue
        labels = _labels(metric)
        if all(labels.get(key) == wanted for key, wanted in need.items()):
            total += value
    return total


def _round(v: Optional[float]) -> Optional[float]:
    if v is None:
        return None
    return round(v, 3)


def server_snapshot(samples: dict[str, float], table: str) -> dict[str, Any]:
    """Cumulative process metrics for one table. Empty `samples` means the scrape failed."""
    if not samples:
        return {"ok": False}

    def stage(family: str, name: str) -> Optional[float]:
        return _round(hist_avg_ms(samples, family, table, name))

    write_sum, write_count = hist_sum_count(samples, WRITE_STAGE, table, "total")
    lock_sum, lock_count = hist_sum_count(samples, WRITE_STAGE, table, "lock_wait")
    mutate_sum, mutate_count = hist_sum_count(samples, WRITE_STAGE, table, "mutate")
    prepare_sum, prepare_count = hist_sum_count(samples, WRITE_STAGE, table, "prepare")
    query_sum, query_count = hist_sum_count(samples, QUERY_STAGE, table, "total")
    plan_sum, plan_count = hist_sum_count(samples, QUERY_STAGE, table, "plan")
    index_sum, index_count = hist_sum_count(samples, QUERY_STAGE, table, "index")
    point_sum, point_count = hist_sum_count(samples, QUERY_STAGE, table, "point_read")
    scan_sum, scan_count = hist_sum_count(samples, QUERY_STAGE, table, "data_scan")

    return {
        "ok": True,
        "write_prepare_avg_ms": stage(WRITE_STAGE, "prepare"),
        "write_lock_wait_avg_ms": stage(WRITE_STAGE, "lock_wait"),
        "write_mutate_avg_ms": stage(WRITE_STAGE, "mutate"),
        "write_total_avg_ms": stage(WRITE_STAGE, "total"),
        "query_plan_avg_ms": stage(QUERY_STAGE, "plan"),
        "query_index_avg_ms": stage(QUERY_STAGE, "index"),
        "query_point_read_avg_ms": stage(QUERY_STAGE, "point_read"),
        "query_data_scan_avg_ms": stage(QUERY_STAGE, "data_scan"),
        "query_total_avg_ms": stage(QUERY_STAGE, "total"),
        "optimize_lock_wait_avg_ms": stage(OPTIMIZE_STAGE, "lock_wait"),
        "optimize_total_avg_ms": stage(OPTIMIZE_STAGE, "total"),
        "index_compact_avg_ms": _round(hist_avg_ms(samples, INDEX_COMPACT, table)),
        "write_requests": counter(samples, "iceberg_index_write_requests_total", table),
        "write_conflicts": counter(samples, "iceberg_index_write_conflicts_total", table),
        "write_errors": counter(samples, "iceberg_index_write_errors_total", table),
        "write_rows": counter(samples, "iceberg_index_write_rows_total", table),
        "query_requests": counter(samples, "iceberg_index_query_requests_total", table),
        "layout_scans": counter(samples, "iceberg_index_query_layout_scans_total", table),
        "used_index": counter(samples, "iceberg_index_query_used_index_total", table),
        "catchup_files": counter(samples, "iceberg_index_query_catchup_files_total", table),
        "footer_hits": counter(samples, "iceberg_index_query_footer_hits_total", table),
        "footer_misses": counter(samples, "iceberg_index_query_footer_misses_total", table),
        "optimize_runs": counter(samples, "iceberg_index_optimize_runs_total", table),
        "optimize_failures": counter(samples, "iceberg_index_optimize_failures_total", table),
        "optimize_skips": counter(samples, "iceberg_index_optimize_skips_total", table),
        "index_compact_runs": counter(samples, "iceberg_index_index_compact_runs_total", table),
        "index_compact_failures": counter(samples, "iceberg_index_index_compact_failures_total", table),
        "ingest_admissions": labeled_sum(samples, "iceberg_index_ingest_admissions_total", table=table),
        "ingest_flushes": labeled_sum(samples, "iceberg_index_ingest_flushes_total", table=table, outcome="success"),
        "ingest_rejections": labeled_sum(samples, "iceberg_index_ingest_rejections_total", table=table),
        "ingest_retained_high_water": samples.get('iceberg_index_ingest_pool_high_water_bytes{pool="retained"}', 0.0),
        "_raw": {
            "write_sum": write_sum,
            "write_count": write_count,
            "lock_sum": lock_sum,
            "lock_count": lock_count,
            "mutate_sum": mutate_sum,
            "mutate_count": mutate_count,
            "prepare_sum": prepare_sum,
            "prepare_count": prepare_count,
            "query_sum": query_sum,
            "query_count": query_count,
            "plan_sum": plan_sum,
            "plan_count": plan_count,
            "index_sum": index_sum,
            "index_count": index_count,
            "point_sum": point_sum,
            "point_count": point_count,
            "scan_sum": scan_sum,
            "scan_count": scan_count,
        },
    }


def _delta_avg_ms(prev_raw: dict[str, float], curr_raw: dict[str, float], sum_key: str, count_key: str) -> Optional[float]:
    ds = curr_raw.get(sum_key, 0.0) - prev_raw.get(sum_key, 0.0)
    dc = curr_raw.get(count_key, 0.0) - prev_raw.get(count_key, 0.0)
    if dc <= 0:
        return None
    return round((ds / dc) * 1000.0, 3)


def interval_stages(prev: Optional[dict[str, Any]], curr: dict[str, Any]) -> dict[str, Optional[float]]:
    """Average duration of samples that arrived since the previous scrape."""
    if not curr.get("ok") or not prev or not prev.get("ok"):
        return {}
    prev_raw = prev.get("_raw") or {}
    curr_raw = curr.get("_raw") or {}
    return {
        "write_prepare_ms": _delta_avg_ms(prev_raw, curr_raw, "prepare_sum", "prepare_count"),
        "write_lock_wait_ms": _delta_avg_ms(prev_raw, curr_raw, "lock_sum", "lock_count"),
        "write_mutate_ms": _delta_avg_ms(prev_raw, curr_raw, "mutate_sum", "mutate_count"),
        "write_total_ms": _delta_avg_ms(prev_raw, curr_raw, "write_sum", "write_count"),
        "query_total_ms": _delta_avg_ms(prev_raw, curr_raw, "query_sum", "query_count"),
        "query_plan_ms": _delta_avg_ms(prev_raw, curr_raw, "plan_sum", "plan_count"),
        "query_index_ms": _delta_avg_ms(prev_raw, curr_raw, "index_sum", "index_count"),
        "query_point_read_ms": _delta_avg_ms(prev_raw, curr_raw, "point_sum", "point_count"),
        "query_data_scan_ms": _delta_avg_ms(prev_raw, curr_raw, "scan_sum", "scan_count"),
    }


def without_raw(server: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in server.items() if k != "_raw"}
