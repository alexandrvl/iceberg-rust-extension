"""Query-soak key sampling and scan accounting."""

from __future__ import annotations

from typing import Any


def key_sample_sql(table: str, limit: int) -> str:
    return (
        "SELECT interval_id, surrogate_key, interval_start, value, status, active "
        f"FROM {table} WHERE active ORDER BY random() LIMIT {int(limit)}"
    )


def scan_ran(qstats: dict[str, Any]) -> bool:
    if qstats.get("layout_scan"):
        return True
    if int(qstats.get("data_scan_us") or 0) > 0:
        return True
    if int(qstats.get("fallback_files") or 0) > 0:
        return True
    if int(qstats.get("sidecar_scan_files") or 0) > 0:
        return True
    if qstats.get("used_index") is False:
        return True
    return False
