"""Dedicated  query soak against an already-filled meter_readings table."""

from __future__ import annotations

import asyncio
import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from typing import Any

import aiohttp
import numpy as np
import trino
import uvloop

from config import load_spec, soak_settings
from verifier import TestVerifier, qualified_table

SHAPES = ("interval_1", "interval_50", "pk_1", "cover_1", "part_1")


def _percentiles(values: list[float]) -> dict[str, float]:
    if not values:
        return {"p50": 0.0, "p90": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "avg": 0.0, "count": 0}
    arr = np.array(values)
    return {
        "p50": float(np.percentile(arr, 50)),
        "p90": float(np.percentile(arr, 90)),
        "p95": float(np.percentile(arr, 95)),
        "p99": float(np.percentile(arr, 99)),
        "max": float(np.max(arr)),
        "avg": float(np.mean(arr)),
        "count": int(len(values)),
    }


def load_keys(config: dict[str, Any], limit: int = 2000) -> list[dict[str, Any]]:
    table = qualified_table(config["trino_catalog"], config["table_ns"], config["table_name"])
    conn = trino.dbapi.connect(
        host=config["trino_host"],
        port=config["trino_port"],
        user=config["trino_user"],
        catalog=config["trino_catalog"],
        schema=config["table_ns"],
    )
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT interval_id, surrogate_key, interval_start, value, status, active "
            f"FROM {table} WHERE active LIMIT {int(limit)}"
        )
        rows = []
        for interval_id, surrogate_key, interval_start, value, status, active in cur.fetchall():
            start = interval_start.isoformat() if hasattr(interval_start, "isoformat") else str(interval_start)
            rows.append(
                {
                    "interval_id": interval_id,
                    "surrogate_key": surrogate_key,
                    "interval_start": start,
                    "value": value,
                    "status": status,
                    "active": active,
                }
            )
        return rows
    finally:
        cur.close()
        conn.close()


def build_payload(shape: str, keys: list[dict[str, Any]]) -> dict[str, Any]:
    if shape == "interval_50":
        chosen = [keys[random.randrange(len(keys))]["interval_id"] for _ in range(min(50, len(keys)))]
        return {
            "column": "interval_id",
            "keys": chosen,
            "select": ["surrogate_key", "interval_id", "value", "status", "active"],
        }
    row = keys[random.randrange(len(keys))]
    if shape == "pk_1":
        return {"column": "surrogate_key", "keys": [row["surrogate_key"]]}
    if shape == "cover_1":
        return {
            "column": "interval_id",
            "keys": [row["interval_id"]],
            "select": ["interval_id", "surrogate_key", "value", "status", "active"],
        }
    if shape == "part_1":
        return {
            "column": "interval_id",
            "keys": [row["interval_id"]],
            "select": ["surrogate_key", "interval_id", "value", "status", "active"],
            "partition": {"interval_start": row["interval_start"]},
        }
    return {
        "column": "interval_id",
        "keys": [row["interval_id"]],
        "select": ["surrogate_key", "interval_id", "value", "status", "active"],
    }


async def query_worker(
    worker_id: int,
    session: aiohttp.ClientSession,
    stop_event: asyncio.Event,
    config: dict[str, Any],
    keys: list[dict[str, Any]],
    stats: dict[str, Any],
) -> None:
    url = f"{config['rest_url']}/v1/tables/{config['table_ns']}/{config['table_name']}/query"
    headers = {"Authorization": f"Bearer {config['read_token']}", "Content-Type": "application/json"}
    while not stop_event.is_set():
        shape = SHAPES[random.randrange(len(SHAPES))]
        payload = build_payload(shape, keys)
        t0 = time.time()
        ok = False
        used_index = None
        data_scan_us = None
        matched = 0
        try:
            async with session.post(url, json=payload, headers=headers, timeout=aiohttp.ClientTimeout(total=60)) as resp:
                body = await resp.json(content_type=None)
                latency_ms = (time.time() - t0) * 1000.0
                ok = resp.status == 200
                if ok and isinstance(body, dict):
                    qstats = body.get("stats") or {}
                    used_index = qstats.get("used_index")
                    data_scan_us = qstats.get("data_scan_us")
                    matched = int(qstats.get("matched_rows") or len(body.get("rows") or []))
                elif not ok:
                    print(f"[Query {worker_id}] HTTP {resp.status}: {str(body)[:200]}")
        except Exception as exc:
            latency_ms = (time.time() - t0) * 1000.0
            print(f"[Query {worker_id}] error: {exc}")
        async with stats["lock"]:
            stats["attempts"] += 1
            if ok:
                stats["ok"] += 1
            else:
                stats["fail"] += 1
            stats["latencies"].append(latency_ms)
            bucket = stats["shapes"].setdefault(shape, {"ok": 0, "fail": 0, "latencies": [], "used_index": 0, "scan": 0})
            if ok:
                bucket["ok"] += 1
                bucket["latencies"].append(latency_ms)
                if used_index:
                    bucket["used_index"] += 1
                if data_scan_us:
                    bucket["scan"] += 1
            else:
                bucket["fail"] += 1
            stats["matched_rows"] += matched


async def scrape(session: aiohttp.ClientSession, url: str, token: str) -> str:
    try:
        async with session.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=aiohttp.ClientTimeout(total=5)) as resp:
            return await resp.text()
    except Exception as exc:
        return f"scrape failed: {exc}"


async def main_async() -> None:
    spec = load_spec()
    config = soak_settings(spec)
    duration_sec = config["duration_sec"]
    concurrency = int(config.get("query_concurrency") or config["concurrency"])
    reports_dir = config["reports_dir"]
    os.makedirs(reports_dir, exist_ok=True)

    print("STARTING QUERY SOAK")
    print(f"Duration {config['duration_str']} ({duration_sec:.0f}s), clients={concurrency}, config={config.get('config_id')}")
    keys = load_keys(config)
    if not keys:
        raise RuntimeError("query soak found no active rows; run the write soak first")
    print(f"Loaded {len(keys)} sample keys from Trino")

    stats: dict[str, Any] = {
        "lock": asyncio.Lock(),
        "attempts": 0,
        "ok": 0,
        "fail": 0,
        "matched_rows": 0,
        "latencies": [],
        "shapes": {},
    }
    stop_event = asyncio.Event()
    timeout = aiohttp.ClientTimeout(total=60)
    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300)
    started = datetime.now(timezone.utc)
    t0 = time.time()
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        workers = [
            asyncio.create_task(query_worker(i + 1, session, stop_event, config, keys, stats))
            for i in range(concurrency)
        ]
        try:
            await asyncio.sleep(duration_sec)
        except asyncio.CancelledError:
            pass
        stop_event.set()
        await asyncio.gather(*workers, return_exceptions=True)
        elapsed = time.time() - t0
        writer_metrics = await scrape(session, f"{config['rest_url']}/metrics", config["admin_token"])
        replica_metrics = {}
        replica_urls = [u.strip() for u in os.environ.get("QUERY_METRICS_URLS", "").split(",") if u.strip()]
        for replica in replica_urls:
            replica_metrics[replica] = await scrape(session, f"{replica.rstrip('/')}/metrics", config["admin_token"])

        sample_states = {row["interval_id"]: row for row in keys[:200]}
        verifier = TestVerifier(
            rest_url=config["rest_url"],
            admin_token=config["admin_token"],
            read_token=config["read_token"],
            trino_host=config["trino_host"],
            trino_port=config["trino_port"],
            trino_user=config["trino_user"],
            trino_catalog=config["trino_catalog"],
            trino_schema=config["table_ns"],
            table_name=config["table_name"],
        )
        cross = await verifier.cross_validate_lookups(session, sample_states, max_samples=200)

    shape_summary = {}
    for name, bucket in stats["shapes"].items():
        shape_summary[name] = {
            "ok": bucket["ok"],
            "fail": bucket["fail"],
            "used_index": bucket["used_index"],
            "data_scan": bucket["scan"],
            "latency_ms": _percentiles(bucket["latencies"]),
        }
    qps = stats["ok"] / max(elapsed, 0.001)
    report = {
        "kind": "query-soak",
        "config_id": config.get("config_id"),
        "started_at": started.isoformat(),
        "ended_at": datetime.now(timezone.utc).isoformat(),
        "duration_sec": elapsed,
        "concurrency": concurrency,
        "attempts": stats["attempts"],
        "ok": stats["ok"],
        "fail": stats["fail"],
        "qps": qps,
        "target_qps_stated": 1000000 / 900,
        "latency_ms": _percentiles(stats["latencies"]),
        "shapes": shape_summary,
        "cross_validation": cross,
        "indexes": config.get("indexes"),
        "table_properties": config.get("table_properties"),
    }
    with open(os.path.join(reports_dir, "query_report.json"), "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2, default=str)
    with open(os.path.join(reports_dir, "prometheus_writer.txt"), "w", encoding="utf-8") as fh:
        fh.write(writer_metrics)
    for replica, text in replica_metrics.items():
        safe = replica.replace("://", "_").replace("/", "_").replace(":", "_")
        with open(os.path.join(reports_dir, f"prometheus_{safe}.txt"), "w", encoding="utf-8") as fh:
            fh.write(text)
    md = [
        f"# Query soak `{config.get('config_id')}`",
        "",
        f"- Duration: {elapsed:.1f}s",
        f"- Clients: {concurrency}",
        f"- OK/fail: {stats['ok']}/{stats['fail']}",
        f"- Achieved qps: {qps:.2f}",
        f"- Stated 1e6 / 15 min lookup target: {1000000 / 900:.1f} qps",
        f"- Latency p50/p95/p99 ms: {report['latency_ms']['p50']:.1f} / {report['latency_ms']['p95']:.1f} / {report['latency_ms']['p99']:.1f}",
        f"- Parity: {cross}",
        "",
        "| Shape | OK | Fail | used_index | data_scan | p50 ms | p95 ms |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for name, bucket in shape_summary.items():
        lat = bucket["latency_ms"]
        md.append(
            f"| {name} | {bucket['ok']} | {bucket['fail']} | {bucket['used_index']} | {bucket['data_scan']} | {lat['p50']:.1f} | {lat['p95']:.1f} |"
        )
    with open(os.path.join(reports_dir, "query_report.md"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(md) + "\n")
    print(f"Query soak qps={qps:.2f} ok={stats['ok']} fail={stats['fail']} p95={report['latency_ms']['p95']:.1f}ms")
    if stats["fail"] or not cross.get("pass"):
        sys.exit(1)


def main() -> None:
    uvloop.install()
    asyncio.run(main_async())


if __name__ == "__main__":
    main()
