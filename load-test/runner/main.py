import asyncio
import os
import random
import sys
import time
from typing import Dict, Any
import aiohttp
import uvloop
import trino

from oracle import AccountingOracle
from generator import SmartMeterDataGenerator
from verifier import TestVerifier
from reporter import ReportGenerator

def parse_duration(d_str: str) -> float:
    d_str = d_str.strip().lower()
    if d_str.endswith("h"):
        return float(d_str[:-1]) * 3600.0
    if d_str.endswith("m"):
        return float(d_str[:-1]) * 60.0
    if d_str.endswith("s"):
        return float(d_str[:-1])
    return float(d_str)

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
        for attempt in range(max_retries):
            t0 = time.time()
            try:
                async with session.post(
                    write_url,
                    json=payload,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=90)
                ) as resp:
                    lat_ms = (time.time() - t0) * 1000.0
                    if resp.status == 200:
                        oracle.record_write(
                            batch_size=len(records),
                            fresh=fresh,
                            duplicates=dups,
                            revisions=revs,
                            deactivations=deacts,
                            latency_ms=lat_ms,
                            success=True,
                            samples=samples,
                        )
                        committed = True
                        break
                    elif resp.status == 409:
                        backoff = random.uniform(0.15, 0.35) * (1.8 ** attempt)
                        print(f"[Worker {worker_id}] Catalog commit conflict (409). Retrying attempt {attempt+1}/{max_retries} in {backoff:.2f}s...")
                        await asyncio.sleep(backoff)
                        continue
                    else:
                        body = await resp.text()
                        print(f"[Worker {worker_id}] Write failed: {resp.status} - {body[:200]}")
                        break
            except Exception as e:
                print(f"[Worker {worker_id}] Request exception on attempt {attempt+1}: {e}")
                await asyncio.sleep(0.5)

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

async def progress_monitor(stop_event: asyncio.Event, duration_sec: float, oracle: AccountingOracle):
    start_t = time.time()
    last_rows = 0
    last_t = start_t

    while not stop_event.is_set():
        await asyncio.sleep(10)
        now = time.time()
        elapsed = now - start_t
        metrics = oracle.get_expected_metrics()
        latencies = oracle.get_latency_stats()
        
        total_rows = (
            metrics["total_fresh_rows"]
            + metrics["total_duplicate_rows"]
            + metrics["total_revision_rows"]
            + metrics["total_deactivation_rows"]
        )
        
        delta_rows = total_rows - last_rows
        delta_t = now - last_t
        current_rows_per_sec = delta_rows / max(0.1, delta_t)
        last_rows = total_rows
        last_t = now
        
        pct = min(100.0, (elapsed / duration_sec) * 100.0)
        p50 = latencies["write"]["p50"]
        p95 = latencies["write"]["p95"]
        p99 = latencies["write"]["p99"]

        print(
            f"[{elapsed:.0f}s / {duration_sec:.0f}s ({pct:.1f}%)] "
            f"Total Rows: {total_rows:,} | "
            f"Rate: {current_rows_per_sec:,.0f} rows/s | "
            f"Reqs: {metrics['successful_write_requests']:,} OK, {metrics['failed_write_requests']} Err | "
            f"Lookups: {metrics['successful_query_requests']:,} | "
            f"Write Latency: p50={p50:.1f}ms, p95={p95:.1f}ms, p99={p99:.1f}ms"
        )

async def main_async():
    rest_url = os.environ.get("REST_SERVER_URL", "http://iceberg-rest-server:8080")
    trino_host = os.environ.get("TRINO_HOST", "trino")
    trino_port = int(os.environ.get("TRINO_PORT", "8080"))
    trino_user = os.environ.get("TRINO_USER", "loadtest")
    trino_catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    table_ns = os.environ.get("TRINO_SCHEMA", "metering")
    table_name = os.environ.get("TABLE_NAME", "meter_readings")
    write_token = os.environ.get("WRITE_TOKEN", "write-token-loadtest-222")
    read_token = os.environ.get("READ_TOKEN", "read-token-loadtest-111")
    admin_token = os.environ.get("ADMIN_TOKEN", "admin-token-loadtest-999")
    
    duration_str = os.environ.get("LOAD_TEST_DURATION", "3h")
    duration_sec = parse_duration(duration_str)
    
    simulated_customers = int(os.environ.get("SIMULATED_CUSTOMERS", "1000000"))
    concurrency = int(os.environ.get("CONCURRENCY", "8"))
    min_batch = int(os.environ.get("MIN_BATCH_SIZE", "1"))
    max_batch = int(os.environ.get("MAX_BATCH_SIZE", "5000"))
    duplicate_rate = float(os.environ.get("DUPLICATE_RATE", "0.05"))
    revision_rate = float(os.environ.get("REVISION_RATE", "0.03"))
    reports_dir = os.environ.get("REPORTS_DIR", "/reports")

    config = {
        "rest_url": rest_url,
        "trino_host": trino_host,
        "trino_port": trino_port,
        "trino_user": trino_user,
        "trino_catalog": trino_catalog,
        "table_ns": table_ns,
        "table_name": table_name,
        "write_token": write_token,
        "read_token": read_token,
        "admin_token": admin_token,
        "duration_str": duration_str,
        "duration_sec": duration_sec,
        "simulated_customers": simulated_customers,
        "concurrency": concurrency,
        "min_batch_size": min_batch,
        "max_batch_size": max_batch,
        "duplicate_rate": duplicate_rate,
        "revision_rate": revision_rate,
        "reports_dir": reports_dir,
    }

    print("\n==========================================")
    print("STARTING SMART METER BLACK-BOX LOAD TEST")
    print(f"Target Duration: {duration_str} ({duration_sec:.0f} seconds)")
    print(f"Customers Pool: {simulated_customers:,}")
    print(f"Workers (Concurrency): {concurrency}")
    print(f"Batch Range: [{min_batch}, {max_batch}] rows")
    print(f"Duplicate Rate: {duplicate_rate * 100:.1f}%, Revision Rate: {revision_rate * 100:.1f}%")
    print("==========================================\n")

    await wait_for_services(rest_url, trino_host, trino_port)

    oracle = AccountingOracle(sample_limit=1000)
    stop_event = asyncio.Event()

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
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
        monitor = asyncio.create_task(progress_monitor(stop_event, duration_sec, oracle))

        # Run for specified duration
        start_time = time.time()
        try:
            await asyncio.sleep(duration_sec)
        except asyncio.CancelledError:
            pass

        actual_duration = time.time() - start_time
        print(f"\nTarget duration reached ({actual_duration:.1f}s). Stopping workers...")
        stop_event.set()
        await asyncio.gather(*workers, return_exceptions=True)
        monitor.cancel()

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

        # 1. Trino Optimize
        print("Triggering Trino table optimization...")
        optimize_result = verifier.execute_trino_optimize()
        print(f"Trino optimize result: {optimize_result}")

        # 2. Refresh secondary indexes after Trino compaction
        print("Refreshing secondary indexes to align with compacted files...")
        refresh_info = await verifier.refresh_indexes(session)
        print(f"Index refresh result: {refresh_info}")

        # 3. Verify index health and sync status
        print("Revalidating secondary index health and synchronization...")
        index_health = await verifier.verify_indexes_health(session)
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
        sample_records = oracle.get_sample_records()
        cross_validation = await verifier.cross_validate_lookups(session, sample_records, max_samples=200)
        badge = "✅" if cross_validation["pass"] else "❌"
        print(f"  {badge} Cross-engine verification: {cross_validation}")

        # 6. Generate Markdown Report
        reporter = ReportGenerator(reports_dir)
        latency_stats = oracle.get_latency_stats()
        report_file = reporter.generate(
            config=config,
            duration_sec=actual_duration,
            expected_metrics=expected_metrics,
            latency_stats=latency_stats,
            optimize_result=optimize_result,
            index_health=index_health,
            trino_invariants=trino_invariants,
            cross_validation=cross_validation,
        )

        all_passed = (
            optimize_result.get("success", False)
            and index_health.get("pass", False)
            and all(check.get("pass", False) for check in trino_invariants.values())
            and cross_validation.get("pass", False)
        )
        if not all_passed:
            print("❌ Load test verification FAILED. See report for details.")
            sys.exit(1)
        else:
            print("✅ Load test verification PASSED with 100% integrity!")
            sys.exit(0)

def main():
    uvloop.install()
    asyncio.run(main_async())

if __name__ == "__main__":
    main()
