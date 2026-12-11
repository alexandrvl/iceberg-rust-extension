import asyncio
import os
import random
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional
import aiohttp
import uvloop
import trino

from artifacts import RunArtifacts
from config import load_spec, soak_settings
from generator import SmartMeterDataGenerator
from indexes import ensure_indexes
from oracle import AccountingOracle
from prom import interval_stages, merge_prom_samples, parse_prom_samples, server_snapshot, without_raw
from replay import accepted_batch, write_action
from reporter import ReportGenerator
from verifier import TestVerifier

async def wait_for_services(rest_url: str, trino_host: str, trino_port: int):
    print("Waiting for REST server and Trino to be ready...")
    async with aiohttp.ClientSession() as session:
        for attempt in range(1, 60):
            try:
                async with session.get(f"{rest_url}/health", timeout=aiohttp.ClientTimeout(total=3)) as resp:
                    if resp.status == 200:
                        print("REST server is HEALTHY.")
                        break
            except Exception:
                pass
            await asyncio.sleep(2)
        else:
            raise RuntimeError("Timed out waiting for REST server health check")

    for attempt in range(1, 60):
        try:
            conn = trino.dbapi.connect(
                host=trino_host,
                port=trino_port,
                user="healthcheck",
            )
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchone()
            cur.close()
            conn.close()
            print("Trino is HEALTHY.")
            break
        except Exception:
            await asyncio.sleep(2)
    else:
        raise RuntimeError("Timed out waiting for Trino")

async def worker_loop(
    worker_id: int,
    session: aiohttp.ClientSession,
    stop_event: asyncio.Event,
    config: Dict[str, Any],
    generator: SmartMeterDataGenerator,
    oracle: AccountingOracle,
):
    rest_url = config["rest_url"]
    table_ns = config["table_ns"]
    table_name = config["table_name"]
    write_token = config["write_token"]
    read_token = config["read_token"]
    min_batch = config["min_batch_size"]
    max_batch = config["max_batch_size"]
    managed = bool(config.get("managed_ingest", True))

    write_url = f"{rest_url}/v1/tables/{table_ns}/{table_name}/write"
    headers = {
        "Authorization": f"Bearer {write_token}",
        "Content-Type": "application/json",
    }

    while not stop_event.is_set():
        target_size = random.randint(min_batch, max_batch)
        
        # Generate batch with duplicates & revisions (using REST lookups where applicable)
        try:
            records, fresh, dups, revs, deacts, samples = await generator.generate_batch(
                session=session,
                rest_url=rest_url,
                read_token=read_token,
                table_ns=table_ns,
                table_name=table_name,
                target_size=target_size,
                oracle=oracle,
            )
        except Exception as e:
            print(f"[Worker {worker_id}] Error generating batch: {e}")
            await asyncio.sleep(1)
            continue

        if not records:
            continue

        payload = {
            "mode": "merge_on_read",
            "records": records,
        }

        max_retries = 6
        committed = False
        latency_ms = 0.0
        for attempt in range(max_retries):
            oracle.record_attempt()
            t0 = time.time()
            try:
                async with session.post(
                    write_url,
                    json=payload,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=90)
                ) as resp:
                    latency_ms = (time.time() - t0) * 1000.0
                    if resp.status == 200:
                        body = await resp.json(content_type=None)
                        applied = body.get("rows_applied") if isinstance(body, dict) else None
                        superseded = body.get("rows_superseded") if isinstance(body, dict) else None
                        if not accepted_batch(applied, superseded, len(records)):
                            print(
                                f"[Worker {worker_id}] Write committed a different batch: "
                                f"applied={applied} superseded={superseded} submitted={len(records)}"
                            )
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
                    body = await resp.text()
                    action = write_action(resp.status, body, managed)
                    if action == "retry" and attempt + 1 < max_retries:
                        backoff = random.uniform(0.15, 0.35) * (1.8 ** attempt)
                        print(
                            f"[Worker {worker_id}] Retryable write {resp.status}. "
                            f"Attempt {attempt+1}/{max_retries} in {backoff:.2f}s..."
                        )
                        await asyncio.sleep(backoff)
                        continue
                    print(f"[Worker {worker_id}] Write failed: {resp.status} - {body[:200]}")
                    break
            except Exception as e:
                # A lost response may already have been admitted. Do not send it again.
                print(f"[Worker {worker_id}] Request exception on attempt {attempt+1} (not replayed): {e}")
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

        # Brief yield to event loop
        await asyncio.sleep(0.01)

async def _get_metrics(session: aiohttp.ClientSession, url: str, token: str) -> tuple[int, str, dict]:
    try:
        async with session.get(
            url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            text = await resp.text()
            if resp.status != 200:
                return resp.status, text, {}
            return resp.status, text, parse_prom_samples(text)
    except Exception as e:
        return 0, str(e), {}


async def scrape_server_metrics(session: aiohttp.ClientSession, rest_url: str, token: str) -> tuple[int, str, dict]:
    status, text, samples = await _get_metrics(session, f"{rest_url}/metrics", token)
    maint = os.environ.get("MAINT_SERVER_URL", "").strip().rstrip("/")
    if status == 200 and maint:
        mstatus, mtext, msamples = await _get_metrics(session, f"{maint}/metrics", token)
        if mstatus == 200:
            samples = merge_prom_samples(samples, msamples)
            text = text + "\n# iceberg-rest-maint\n" + mtext
    return status, text, samples


def build_tick(
    elapsed: float,
    now: float,
    oracle: AccountingOracle,
    last_rows: int,
    last_t: float,
    table: str,
    prom_samples: dict,
    prev_server: Optional[dict],
) -> tuple[dict, int, float]:
    metrics = oracle.get_expected_metrics()
    latencies = oracle.get_latency_stats()
    total_rows = (
        metrics["total_fresh_rows"]
        + metrics["total_duplicate_rows"]
        + metrics["total_revision_rows"]
        + metrics["total_deactivation_rows"]
    )
    delta_t = max(0.1, now - last_t)
    rows_per_sec = (total_rows - last_rows) / delta_t
    server = server_snapshot(prom_samples, table)
    interval = interval_stages(prev_server, server)
    sample = {
        "elapsed_s": round(elapsed, 1),
        "iso_time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
        "client": {
            "rows_total": total_rows,
            "rows_per_sec": round(rows_per_sec, 1),
            "write_ok": metrics["successful_write_requests"],
            "write_err": metrics["failed_write_requests"],
            "write_attempts": metrics["write_attempts"],
            "query_ok": metrics["successful_query_requests"],
            "write_p50_ms": round(latencies["write"]["p50"], 2),
            "write_p95_ms": round(latencies["write"]["p95"], 2),
            "write_p99_ms": round(latencies["write"]["p99"], 2),
            "query_p50_ms": round(latencies["query"]["p50"], 2),
        },
        "server": without_raw(server),
        "interval": interval,
    }
    return sample, total_rows, now


def print_tick(sample: dict, duration_sec: float) -> None:
    c = sample["client"]
    srv = sample.get("server") or {}
    iv = sample.get("interval") or {}
    elapsed = sample["elapsed_s"]
    pct = min(100.0, (elapsed / max(1.0, duration_sec)) * 100.0)

    def fmt(v):
        return "n/a" if v is None else f"{v:.1f}ms"

    lock_ms = iv.get("write_lock_wait_ms") if iv.get("write_lock_wait_ms") is not None else srv.get("write_lock_wait_avg_ms")
    mutate_ms = iv.get("write_mutate_ms") if iv.get("write_mutate_ms") is not None else srv.get("write_mutate_avg_ms")
    prepare_ms = iv.get("write_prepare_ms") if iv.get("write_prepare_ms") is not None else srv.get("write_prepare_avg_ms")
    query_ms = iv.get("query_total_ms") if iv.get("query_total_ms") is not None else srv.get("query_total_avg_ms")
    server_bit = ""
    if srv.get("ok"):
        server_bit = (
            f" | srv write prepare={fmt(prepare_ms)} lock={fmt(lock_ms)} mutate={fmt(mutate_ms)}"
            f" query={fmt(query_ms)} layout_scan={srv.get('layout_scans', 0):.0f}"
            f" optimize={srv.get('optimize_runs', 0):.0f}/{srv.get('optimize_failures', 0):.0f}"
            f" idx_compact={srv.get('index_compact_runs', 0):.0f}/{srv.get('index_compact_failures', 0):.0f}"
            f" ingest admit={srv.get('ingest_admissions', 0):.0f}"
            f" flush={srv.get('ingest_flushes', 0):.0f}"
            f" reject={srv.get('ingest_rejections', 0):.0f}"
        )
    print(
        f"[{elapsed:.0f}s / {duration_sec:.0f}s ({pct:.1f}%)] "
        f"Total Rows: {c['rows_total']:,} | "
        f"Rate: {c['rows_per_sec']:,.0f} rows/s | "
        f"Reqs: {c['write_ok']:,} OK, {c['write_err']} Err, {c.get('write_attempts', 0)} attempts | "
        f"Lookups: {c['query_ok']:,} | "
        f"Write Latency: p50={c['write_p50_ms']:.1f}ms, p95={c['write_p95_ms']:.1f}ms, p99={c['write_p99_ms']:.1f}ms"
        f"{server_bit}"
    )


async def progress_monitor(
    session: aiohttp.ClientSession,
    stop_event: asyncio.Event,
    duration_sec: float,
    oracle: AccountingOracle,
    rest_url: str,
    admin_token: str,
    table: str,
    artifacts: RunArtifacts,
    start_t: float,
):
    last_rows = 0
    last_t = start_t
    prev_server: Optional[dict] = None
    last_prom_text = ""

    async def tick() -> None:
        nonlocal last_rows, last_t, prev_server, last_prom_text
        now = time.time()
        status, text, prom_samples = await scrape_server_metrics(session, rest_url, admin_token)
        if status == 200:
            last_prom_text = text
        server_now = server_snapshot(prom_samples, table)
        sample, last_rows, last_t = build_tick(
            elapsed=now - start_t,
            now=now,
            oracle=oracle,
            last_rows=last_rows,
            last_t=last_t,
            table=table,
            prom_samples=prom_samples,
            prev_server=prev_server,
        )
        if status != 200:
            sample["server"]["scrape_status"] = status
        prev_server = server_now
        artifacts.append_sample(sample)
        print_tick(sample, duration_sec)

    await tick()
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=10.0)
        except asyncio.TimeoutError:
            pass
        await tick()
    if last_prom_text:
        artifacts.write_prometheus_final(last_prom_text)

async def main_async():
    spec = load_spec()
    config = soak_settings(spec)
    rest_url = config["rest_url"]
    trino_host = config["trino_host"]
    trino_port = config["trino_port"]
    trino_user = config["trino_user"]
    trino_catalog = config["trino_catalog"]
    table_ns = config["table_ns"]
    table_name = config["table_name"]
    read_token = config["read_token"]
    admin_token = config["admin_token"]
    duration_str = config["duration_str"]
    duration_sec = config["duration_sec"]
    simulated_customers = config["simulated_customers"]
    concurrency = config["concurrency"]
    min_batch = config["min_batch_size"]
    max_batch = config["max_batch_size"]
    duplicate_rate = config["duplicate_rate"]
    revision_rate = config["revision_rate"]
    reports_dir = config["reports_dir"]
    dynamic_indexes = config["dynamic_indexes"]

    print("\n==========================================")
    print("STARTING SMART METER BLACK-BOX LOAD TEST")
    print(f"Config: {config.get('config_path')}")
    print(f"Target Duration: {duration_str} ({duration_sec:.0f} seconds)")
    print(f"Customers Pool: {simulated_customers:,}")
    print(f"Workers (Concurrency): {concurrency}")
    print(f"Batch Range: [{min_batch}, {max_batch}] rows")
    print(f"Duplicate Rate: {duplicate_rate * 100:.1f}%, Revision Rate: {revision_rate * 100:.1f}%")
    if config["managed_ingest"]:
        print("Ingest: windowed ring (retry conflict and buffer_full only; do not replay a lost response)")
    else:
        print("Ingest: legacy responses (a 409 is recorded, not replayed)")
    print(f"Dynamic indexes: {'ON (no idx_interval_id; wait for auto_interval_id)' if dynamic_indexes else 'OFF (operator covering index)'}")
    print("==========================================\n")

    await wait_for_services(rest_url, trino_host, trino_port)

    oracle = AccountingOracle(sample_limit=1000)
    stop_event = asyncio.Event()
    artifacts = RunArtifacts(reports_dir)
    artifacts.write_manifest(config)
    print(f"Writing run artifacts to {artifacts.dir}")

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        print("Ensuring secondary indexes via iceberg-rest-server HTTP...")
        await ensure_indexes(
            session,
            rest_url,
            admin_token,
            table_ns,
            table_name,
            config["indexes"],
            dynamic_indexes,
        )

        # Spawn workers with partitioned generators
        workers = [
            asyncio.create_task(
                worker_loop(
                    i + 1,
                    session,
                    stop_event,
                    config,
                    SmartMeterDataGenerator(
                        worker_id=i,
                        total_workers=concurrency,
                        simulated_customers=simulated_customers,
                        duplicate_rate=duplicate_rate,
                        revision_rate=revision_rate,
                    ),
                    oracle,
                )
            )
            for i in range(concurrency)
        ]
        start_time = time.time()
        monitor = asyncio.create_task(
            progress_monitor(
                session,
                stop_event,
                duration_sec,
                oracle,
                rest_url,
                admin_token,
                f"{table_ns}.{table_name}",
                artifacts,
                start_time,
            )
        )

        # Run for specified duration
        try:
            await asyncio.sleep(duration_sec)
        except asyncio.CancelledError:
            pass

        actual_duration = time.time() - start_time
        print(f"\nTarget duration reached ({actual_duration:.1f}s). Stopping workers...")
        stop_event.set()
        await asyncio.gather(*workers, return_exceptions=True)
        await monitor
        artifacts.write_csv()

        print("\nAll workers stopped. Starting Post-Test Verification...")
        verifier = TestVerifier(
            rest_url=rest_url,
            admin_token=admin_token,
            read_token=read_token,
            trino_host=trino_host,
            trino_port=trino_port,
            trino_user=trino_user,
            trino_catalog=trino_catalog,
            trino_schema=table_ns,
            table_name=table_name,
        )

        # Writer `server.optimize` already compacted during ingest. Trino `EXECUTE optimize`
        # races that loop and writes files without a page index (`layout_scan`). Skip it.
        print("Refreshing secondary indexes after ingest...")
        refresh_info = await verifier.refresh_indexes(session)
        print(f"Index refresh result: {refresh_info}")

        print("Revalidating secondary index health and synchronization...")
        wait_sec = 600.0 if dynamic_indexes else 0.0
        sample_records = oracle.get_sample_records()
        if dynamic_indexes:
            print("DYNAMIC_INDEXES: waiting up to 600s for auto_interval_id (compact-first ticks Skip first)...")
        index_health = await verifier.verify_indexes_health(
            session,
            dynamic_indexes=dynamic_indexes,
            wait_sec=wait_sec,
            sample_keys=list(sample_records.keys()),
        )
        index_badge = "✅" if index_health["pass"] else "❌"
        print(f"  {index_badge} Secondary indexes health: {index_health}")

        # 4. Trino Invariant Checks (including zero 15-minute interval gaps)
        print("Validating data integrity and 15-minute interval contiguity in Trino SQL...")
        expected_metrics = oracle.get_expected_metrics()
        trino_invariants = verifier.run_trino_invariants(expected_metrics)
        for name, res in trino_invariants.items():
            badge = "✅" if res["pass"] else "❌"
            print(f"  {badge} {name}: expected={res['expected']}, actual={res['actual']}")

        # 5. Cross-engine validation
        print("Cross-validating point lookups (REST covering index vs Trino SQL)...")
        cross_validation = await verifier.cross_validate_lookups(session, sample_records, max_samples=200)
        badge = "✅" if cross_validation["pass"] else "❌"
        print(f"  {badge} Cross-engine verification: {cross_validation}")

        # 6. Generate Markdown Report
        reporter = ReportGenerator(reports_dir)
        latency_stats = oracle.get_latency_stats()
        # Terminal write failures (duplicate_key, commit_unknown, lost response, etc.) must
        # fail the soak even when Trino row counts happen to look right.
        write_path_ok = expected_metrics.get("failed_write_requests", 0) == 0
        if not write_path_ok:
            print(
                f"❌ Terminal write failures: failed_write_requests="
                f"{expected_metrics.get('failed_write_requests')}"
            )
        all_passed = (
            write_path_ok
            and index_health.get("pass", False)
            and all(check.get("pass", False) for check in trino_invariants.values())
            and cross_validation.get("pass", False)
        )
        verdict = "PASSED" if all_passed else "FAILED"
        report_file = reporter.generate(
            config=config,
            duration_sec=actual_duration,
            expected_metrics=expected_metrics,
            latency_stats=latency_stats,
            index_health=index_health,
            trino_invariants=trino_invariants,
            cross_validation=cross_validation,
            artifacts=artifacts,
        )
        artifacts.finish_manifest(datetime.now(timezone.utc), actual_duration, verdict)
        artifacts.close()
        print(f"Artifacts: {artifacts.dir} (report {report_file})")
        if not all_passed:
            print("❌ Load test verification FAILED. See report for details.")
            sys.exit(1)
        print("✅ Load test verification PASSED with 100% integrity!")
        sys.exit(0)

def main():
    uvloop.install()
    asyncio.run(main_async())

if __name__ == "__main__":
    main()
