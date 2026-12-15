"""Black-box soak against iceberg-pg-server. Independent of the HTTP runner."""

from __future__ import annotations

import asyncio
import os
import random
import sys
import time
from datetime import datetime, timezone
from typing import Any

import asyncpg
import trino
import uvloop

from artifacts import RunArtifacts
from config import load_spec, soak_settings
from generator import SmartMeterDataGenerator
from main import build_tick, print_tick
from oracle import AccountingOracle
from pg_sql import create_index_sql, ident, insert_sql, lookup_sql, parse_insert_count, pg_write_action, qualified, quote_literal
from reporter import ReportGenerator
from verifier import TestVerifier, compare_lookups, verification_passed, verify_table_rows, print_verify_table


def pg_settings(spec: dict[str, Any]) -> dict[str, Any]:
    config = soak_settings(spec)
    config["transport"] = "pg"
    config["pg_host"] = os.environ.get("PGHOST", "iceberg-pg-server")
    config["pg_port"] = int(os.environ.get("PGPORT", "5432"))
    config["pg_database"] = os.environ.get("PGDATABASE", "ice")
    config["pg_user"] = os.environ.get("PGUSER", "loadtest")
    config["maint_interval_sec"] = float(os.environ.get("PG_MAINT_INTERVAL_SEC", "60"))
    if config["dynamic_indexes"]:
        raise SystemExit("DYNAMIC_INDEXES is the REST auto-index soak. The Postgres runner always creates the YAML indexes.")
    return config


def connect_kwargs(config: dict[str, Any], password: str, timeout: float) -> dict[str, Any]:
    return {
        "host": config["pg_host"],
        "port": config["pg_port"],
        "database": config["pg_database"],
        "user": config["pg_user"],
        "password": password,
        "timeout": min(float(timeout), 30.0),
        "command_timeout": timeout,
        "statement_cache_size": 0,
    }


async def wait_for_services(config: dict[str, Any]) -> None:
    print("Waiting for iceberg-pg-server and Trino...")
    last = "not started"
    for _ in range(60):
        try:
            conn = await asyncpg.connect(**connect_kwargs(config, config["admin_token"], 10))
            try:
                version = await conn.fetchval("SELECT version()")
            finally:
                await conn.close()
            print(f"Postgres is HEALTHY ({version}).")
            break
        except Exception as exc:
            last = f"{type(exc).__name__}: {exc!r}"
            print(f"  still waiting for iceberg-pg-server: {last}")
            await asyncio.sleep(2)
    else:
        raise RuntimeError(f"Timed out waiting for iceberg-pg-server: {last}")

    for _ in range(60):
        try:
            conn = trino.dbapi.connect(host=config["trino_host"], port=config["trino_port"], user="healthcheck")
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchone()
            cur.close()
            conn.close()
            print("Trino is HEALTHY.")
            return
        except Exception:
            await asyncio.sleep(2)
    raise RuntimeError("Timed out waiting for Trino")


async def prepare_table(conn: asyncpg.Connection, config: dict[str, Any]) -> None:
    table = qualified(config["table_ns"], config["table_name"])
    print(f"Setting {table} write mode and primary key...")
    await conn.execute(
        f"ALTER TABLE {table} SET TBLPROPERTIES ("
        "'ext.write-mode' = 'merge_on_read', "
        "'ext.primary-key' = 'surrogate_key')"
    )
    # The wire server splices extended parameters only at execution. asyncpg
    # describes the statement first, and these functions reject a null placeholder.
    table_arg = quote_literal(f"{config['table_ns']}.{config['table_name']}")
    names = {row["name"] for row in await conn.fetch(f"SELECT name FROM iceberg_indexes({table_arg})")}
    # The primary-key index has to exist before the first merge insert.
    ordered = sorted(config["indexes"], key=lambda spec: spec.get("column") != "surrogate_key")
    for spec in ordered:
        if spec["name"] in names:
            print(f"Index `{spec['name']}` already exists.")
            continue
        print(f"Creating index `{spec['name']}` on `{spec['column']}`...")
        await conn.execute(create_index_sql(config["table_ns"], config["table_name"], spec))


async def lookup_rows(conn: asyncpg.Connection, table: str, keys: list[str], oracle: AccountingOracle) -> list[dict[str, Any]]:
    if not keys:
        return []
    t0 = time.time()
    try:
        rows = await conn.fetch(lookup_sql(table, "interval_id", keys))
        oracle.record_query((time.time() - t0) * 1000.0, success=True)
        return [dict(row) for row in rows]
    except Exception as exc:
        oracle.record_query((time.time() - t0) * 1000.0, success=False)
        print(f"Interval lookup failed: {exc}")
        return []


async def worker_loop(
    worker_id: int,
    conn: asyncpg.Connection,
    stop_event: asyncio.Event,
    config: dict[str, Any],
    generator: SmartMeterDataGenerator,
    oracle: AccountingOracle,
) -> None:
    table = qualified(config["table_ns"], config["table_name"])
    min_batch = config["min_batch_size"]
    max_batch = config["max_batch_size"]

    async def lookup(keys: list[str]) -> list[dict[str, Any]]:
        return await lookup_rows(conn, table, keys, oracle)

    while not stop_event.is_set():
        target = random.randint(min_batch, max_batch)
        try:
            records, fresh, dups, revs, deacts, samples = await generator.generate_batch(
                session=None,
                rest_url="",
                read_token="",
                table_ns=config["table_ns"],
                table_name=config["table_name"],
                target_size=target,
                oracle=oracle,
                lookup=lookup,
            )
        except Exception as exc:
            print(f"[Worker {worker_id}] Error generating batch: {exc}")
            await asyncio.sleep(1)
            continue
        if not records:
            continue

        sql = insert_sql(table, records)
        committed = False
        latency_ms = 0.0
        for attempt in range(6):
            oracle.record_attempt()
            t0 = time.time()
            try:
                status = await conn.execute(sql)
                latency_ms = (time.time() - t0) * 1000.0
                applied = parse_insert_count(status)
                if applied != len(records):
                    print(f"[Worker {worker_id}] INSERT tag {status!r} for {len(records)} rows")
                    break
                oracle.record_write(
                    batch_size=len(records),
                    fresh=fresh,
                    duplicates=dups,
                    revisions=revs,
                    deactivations=deacts,
                    latency_ms=latency_ms,
                    success=True,
                    samples=samples,
                )
                committed = True
                break
            except asyncpg.PostgresError as exc:
                action = pg_write_action(getattr(exc, "sqlstate", None), str(exc))
                if action == "retry" and attempt + 1 < 6:
                    backoff = random.uniform(0.15, 0.35) * (1.8 ** attempt)
                    print(f"[Worker {worker_id}] Retryable {exc.sqlstate}. Attempt {attempt + 1}/6 in {backoff:.2f}s...")
                    await asyncio.sleep(backoff)
                    continue
                print(f"[Worker {worker_id}] INSERT failed ({action}): {exc}")
                break
            except Exception as exc:
                print(f"[Worker {worker_id}] INSERT exception on attempt {attempt + 1} (not replayed): {exc}")
                break

        if not committed:
            oracle.record_write(
                batch_size=len(records),
                fresh=0,
                duplicates=0,
                revisions=0,
                deactivations=0,
                latency_ms=0.0,
                success=False,
            )
        await asyncio.sleep(0.01)


async def maintenance_loop(
    conn: asyncpg.Connection,
    stop_event: asyncio.Event,
    config: dict[str, Any],
    stats: dict[str, int],
) -> None:
    interval = config["maint_interval_sec"]
    if interval <= 0:
        print("Maintenance loop disabled (PG_MAINT_INTERVAL_SEC=0).")
        return
    table_arg = quote_literal(f"{config['table_ns']}.{config['table_name']}")
    names = [spec["name"] for spec in config["indexes"]]
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
            return
        except asyncio.TimeoutError:
            pass
        try:
            data = await conn.fetchrow(f"SELECT files_removed, files_added, rows FROM iceberg_compact_data({table_arg})")
            stats["compact_data"] += 1
            print(f"[maint] compact_data removed={data['files_removed']} added={data['files_added']} rows={data['rows']}")
            for name in names:
                idx = await conn.fetchrow(
                    "SELECT entries_before, entries_after, committed FROM iceberg_compact_index("
                    f"{table_arg}, {quote_literal(name)})"
                )
                stats["compact_index"] += 1
                print(f"[maint] compact_index {name} {idx['entries_before']} -> {idx['entries_after']} committed={idx['committed']}")
            expired = await conn.fetchrow(f"SELECT base_expired, index_expired FROM iceberg_expire_snapshots({table_arg})")
            stats["expire"] += 1
            print(f"[maint] expire base={expired['base_expired']} index={expired['index_expired']}")
        except Exception as exc:
            stats["failures"] += 1
            print(f"[maint] failed: {exc}")


async def progress_monitor(
    stop_event: asyncio.Event,
    duration_sec: float,
    oracle: AccountingOracle,
    table: str,
    artifacts: RunArtifacts,
    start_t: float,
    maint: dict[str, int],
) -> None:
    last_rows = 0
    last_t = start_t

    async def tick() -> None:
        nonlocal last_rows, last_t
        now = time.time()
        sample, last_rows, last_t = build_tick(
            elapsed=now - start_t,
            now=now,
            oracle=oracle,
            last_rows=last_rows,
            last_t=last_t,
            table=table,
            prom_samples={},
            prev_server=None,
        )
        sample["server"] = {"ok": False, "note": "iceberg-pg-server has no /metrics"}
        sample["maint"] = dict(maint)
        artifacts.append_sample(sample)
        print_tick(sample, duration_sec)
        print(
            f"  maint compact_data={maint['compact_data']} compact_index={maint['compact_index']} "
            f"expire={maint['expire']} failures={maint['failures']}"
        )

    await tick()
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=10.0)
        except asyncio.TimeoutError:
            pass
        await tick()
    artifacts.write_prometheus_final("iceberg-pg-server does not expose Prometheus metrics.\n")


async def refresh_and_health(conn: asyncpg.Connection, config: dict[str, Any]) -> dict[str, Any]:
    table = qualified(config["table_ns"], config["table_name"])
    for spec in config["indexes"]:
        try:
            rows = await conn.fetch(f"REFRESH INDEX {ident(spec['name'])} ON {table}")
        except asyncpg.PostgresSyntaxError as exc:
            print(f"REFRESH INDEX {spec['name']} skipped: {exc}")
            continue
        print(f"REFRESH INDEX {spec['name']}: {[dict(row) for row in rows]}")
    table_arg = quote_literal(f"{config['table_ns']}.{config['table_name']}")
    listed = await conn.fetch(
        f"SELECT name, \"column\", synced_snapshot_id, valid FROM iceberg_indexes({table_arg})"
    )
    indexes = []
    for row in listed:
        synced_id = row["synced_snapshot_id"]
        synced = bool(row["valid"]) and synced_id is not None
        indexes.append(
            {
                "name": row["name"],
                "column": row["column"],
                "synced_snapshot_id": synced_id,
                "current_snapshot_id": synced_id,
                "synced": synced,
            }
        )
    names = {idx["name"] for idx in indexes}
    expected = {spec["name"] for spec in config["indexes"]}
    healthy = expected.issubset(names) and all(idx["synced"] for idx in indexes if idx["name"] in expected)
    return {"pass": healthy, "indexes": indexes}


async def cross_check(conn: asyncpg.Connection, verifier: TestVerifier, samples: dict[str, Any]) -> dict[str, Any]:
    sampled = [str(iid) for iid in list(samples.keys())[:200]]
    if not sampled:
        return {"total_checked": 0, "mismatches": 0, "pass": False}
    sql = (
        "SELECT interval_id, surrogate_key, value, status, active "
        f"FROM {verifier.full_table} "
        "WHERE interval_id IN (SELECT id FROM UNNEST(?) AS u(id))"
    )
    trino_conn = verifier._connect()
    cur = trino_conn.cursor()
    try:
        cur.execute(sql, [sampled])
        trino_rows = cur.fetchall()
    finally:
        cur.close()
        trino_conn.close()
    table = qualified(verifier.trino_schema, verifier.table_name)
    pg_rows = await lookup_rows(conn, table, sampled, AccountingOracle())
    return compare_lookups(sampled, trino_rows, pg_rows)


async def main_async() -> None:
    spec = load_spec()
    config = pg_settings(spec)
    table = f"{config['table_ns']}.{config['table_name']}"
    print("\n==========================================")
    print("STARTING POSTGRES WIRE SMART METER LOAD TEST")
    print(f"Config: {config.get('config_path')}")
    print(f"Server: {config['pg_host']}:{config['pg_port']} db={config['pg_database']}")
    print(f"Target Duration: {config['duration_str']} ({config['duration_sec']:.0f} seconds)")
    print(f"Customers Pool: {config['simulated_customers']:,}")
    print(f"Workers: {config['concurrency']}")
    print(f"Batch Range: [{config['min_batch_size']}, {config['max_batch_size']}] rows per INSERT")
    print(f"Duplicate Rate: {config['duplicate_rate'] * 100:.1f}%, Revision Rate: {config['revision_rate'] * 100:.1f}%")
    print(f"Maintenance interval: {config['maint_interval_sec']:.0f}s")
    print("==========================================\n")

    await wait_for_services(config)
    oracle = AccountingOracle(sample_limit=1000)
    stop_event = asyncio.Event()
    artifacts = RunArtifacts(config["reports_dir"])
    artifacts.write_manifest(config)
    print(f"Writing run artifacts to {artifacts.dir}")

    admin = await asyncpg.connect(**connect_kwargs(config, config["admin_token"], 900))
    try:
        await prepare_table(admin, config)
    except Exception:
        await admin.close()
        raise

    writers: list[asyncpg.Connection] = []
    workers = []
    for i in range(config["concurrency"]):
        conn = await asyncpg.connect(**connect_kwargs(config, config["write_token"], 180))
        writers.append(conn)
        workers.append(
            asyncio.create_task(
                worker_loop(
                    i + 1,
                    conn,
                    stop_event,
                    config,
                    SmartMeterDataGenerator(
                        worker_id=i,
                        total_workers=config["concurrency"],
                        simulated_customers=config["simulated_customers"],
                        duplicate_rate=config["duplicate_rate"],
                        revision_rate=config["revision_rate"],
                    ),
                    oracle,
                )
            )
        )
    maint_stats = {"compact_data": 0, "compact_index": 0, "expire": 0, "failures": 0}
    maint = asyncio.create_task(maintenance_loop(admin, stop_event, config, maint_stats))
    start = time.time()
    monitor = asyncio.create_task(
        progress_monitor(stop_event, config["duration_sec"], oracle, table, artifacts, start, maint_stats)
    )
    try:
        await asyncio.sleep(config["duration_sec"])
    finally:
        stop_event.set()
    actual = time.time() - start
    print(f"\nTarget duration reached ({actual:.1f}s). Stopping workers...")
    await asyncio.gather(*workers, maint, return_exceptions=True)
    await monitor
    for conn in writers:
        await conn.close()
    artifacts.write_csv()

    print("\nRefreshing indexes and verifying...")
    verifier = TestVerifier(
        rest_url="",
        admin_token=config["admin_token"],
        read_token=config["read_token"],
        trino_host=config["trino_host"],
        trino_port=config["trino_port"],
        trino_user=config["trino_user"],
        trino_catalog=config["trino_catalog"],
        trino_schema=config["table_ns"],
        table_name=config["table_name"],
    )
    try:
        index_health = await refresh_and_health(admin, config)
        reader = await asyncpg.connect(**connect_kwargs(config, config["read_token"], 120))
        try:
            cross = await cross_check(reader, verifier, oracle.get_sample_records())
        finally:
            await reader.close()
    finally:
        await admin.close()

    expected = oracle.get_expected_metrics()
    invariants = verifier.run_trino_invariants(expected)
    print_verify_table(verify_table_rows(invariants, expected, index_health))
    passed = verification_passed(invariants, expected, index_health, cross)
    report = ReportGenerator(config["reports_dir"]).generate(
        config=config,
        duration_sec=actual,
        expected_metrics=expected,
        latency_stats=oracle.get_latency_stats(),
        index_health=index_health,
        trino_invariants=invariants,
        cross_validation=cross,
        artifacts=artifacts,
    )
    artifacts.finish_manifest(datetime.now(timezone.utc), actual, "PASSED" if passed else "FAILED")
    artifacts.close()
    print(f"Artifacts: {artifacts.dir} (report {report})")
    if not passed:
        print("Load test verification FAILED. See report for details.")
        sys.exit(1)
    print("Load test verification PASSED.")


def main() -> None:
    uvloop.install()
    asyncio.run(main_async())


if __name__ == "__main__":
    main()
