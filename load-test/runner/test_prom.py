"""Prometheus scrape parsing and run artifact files."""

import json
import os
import tempfile
import unittest
from datetime import datetime, timezone

from artifacts import RunArtifacts, public_config
from prom import hist_avg_ms, interval_stages, merge_prom_samples, parse_prom_samples, server_snapshot


PROM = """
# HELP iceberg_index_write_stage_duration_seconds Write request duration by stage.
# TYPE iceberg_index_write_stage_duration_seconds histogram
iceberg_index_write_stage_duration_seconds_bucket{stage="lock_wait",table="metering.meter_readings"} 3
iceberg_index_write_stage_duration_seconds_sum{stage="lock_wait",table="metering.meter_readings"} 0.6
iceberg_index_write_stage_duration_seconds_count{stage="lock_wait",table="metering.meter_readings"} 3
iceberg_index_write_stage_duration_seconds_sum{stage="mutate",table="metering.meter_readings"} 0.3
iceberg_index_write_stage_duration_seconds_count{stage="mutate",table="metering.meter_readings"} 3
iceberg_index_write_stage_duration_seconds_sum{stage="total",table="metering.meter_readings"} 1.2
iceberg_index_write_stage_duration_seconds_count{stage="total",table="metering.meter_readings"} 3
# TYPE iceberg_index_write_conflicts_total counter
iceberg_index_write_conflicts_total{table="metering.meter_readings"} 2
# TYPE iceberg_index_optimize_runs_total counter
iceberg_index_optimize_runs_total{table="metering.meter_readings"} 4
iceberg_index_ingest_admissions_total{group="private:metering.meter_readings",mode="merge_on_read",table="metering.meter_readings"} 5
iceberg_index_ingest_flushes_total{group="private:metering.meter_readings",mode="merge_on_read",outcome="success",table="metering.meter_readings"} 2
iceberg_index_ingest_rejections_total{group="private:metering.meter_readings",mode="merge_on_read",reason="buffer_full",table="metering.meter_readings"} 1
iceberg_index_ingest_pool_high_water_bytes{pool="retained"} 40
"""

PROM2 = PROM.replace("0.6", "1.0").replace("count{stage=\"lock_wait\",table=\"metering.meter_readings\"} 3", "count{stage=\"lock_wait\",table=\"metering.meter_readings\"} 5")


class TestProm(unittest.TestCase):
    def test_merges_maintenance_counters_into_the_ingest_scrape(self):
        ingest = parse_prom_samples(PROM)
        maint = parse_prom_samples('iceberg_index_optimize_runs_total{table="metering.meter_readings"} 7\n')
        merged = merge_prom_samples(ingest, maint)
        self.assertEqual(merged['iceberg_index_optimize_runs_total{table="metering.meter_readings"}'], 11.0)
        self.assertEqual(merged['iceberg_index_write_conflicts_total{table="metering.meter_readings"}'], 2.0)

    def test_parses_histogram_average_ms(self):
        samples = parse_prom_samples(PROM)
        table = "metering.meter_readings"
        self.assertAlmostEqual(hist_avg_ms(samples, "iceberg_index_write_stage_duration_seconds", table, "lock_wait"), 200.0)
        snap = server_snapshot(samples, table)
        self.assertTrue(snap["ok"])
        self.assertEqual(snap["write_lock_wait_avg_ms"], 200.0)
        self.assertEqual(snap["write_conflicts"], 2)
        self.assertEqual(snap["optimize_runs"], 4)
        self.assertEqual(snap["ingest_admissions"], 5)
        self.assertEqual(snap["ingest_flushes"], 2)
        self.assertEqual(snap["ingest_rejections"], 1)
        self.assertEqual(snap["ingest_retained_high_water"], 40)

    def test_interval_average_uses_delta(self):
        table = "metering.meter_readings"
        a = server_snapshot(parse_prom_samples(PROM), table)
        b = server_snapshot(parse_prom_samples(PROM2), table)
        iv = interval_stages(a, b)
        # extra 0.4s over 2 samples => 200 ms
        self.assertEqual(iv["write_lock_wait_ms"], 200.0)

    def test_empty_scrape_is_not_ok(self):
        self.assertEqual(server_snapshot({}, "t")["ok"], False)


class TestArtifacts(unittest.TestCase):
    def test_writes_method_metrics_and_strips_tokens(self):
        with tempfile.TemporaryDirectory() as tmp:
            started = datetime(2026, 12, 6, 20, 0, tzinfo=timezone.utc)
            run = RunArtifacts(tmp, started_at=started)
            config = {
                "table_ns": "metering",
                "table_name": "meter_readings",
                "rest_url": "http://iceberg-rest-server:8080",
                "duration_str": "1m",
                "duration_sec": 60.0,
                "concurrency": 2,
                "min_batch_size": 1,
                "max_batch_size": 10,
                "simulated_customers": 100,
                "duplicate_rate": 0.05,
                "revision_rate": 0.03,
                "dynamic_indexes": False,
                "indexes": [{"name": "idx_interval_id", "column": "interval_id"}],
                "config_path": "/app/loadtest.yaml",
                "admin_token": "secret",
                "write_token": "secret",
                "read_token": "secret",
            }
            run.write_manifest(config)
            run.append_sample(
                {
                    "elapsed_s": 10,
                    "iso_time": "2026-12-06T20:00:10Z",
                    "client": {"rows_total": 100, "rows_per_sec": 10, "write_ok": 2, "write_err": 0, "query_ok": 1, "write_p50_ms": 12.0, "write_p95_ms": 20.0, "write_p99_ms": 30.0, "query_p50_ms": 4.0},
                    "server": {"ok": True, "write_lock_wait_avg_ms": 8.0, "write_mutate_avg_ms": 3.0, "write_conflicts": 0, "optimize_runs": 1, "optimize_failures": 0, "index_compact_runs": 0, "index_compact_failures": 0, "layout_scans": 0},
                    "interval": {"write_lock_wait_ms": 9.0, "write_mutate_ms": 2.0, "query_total_ms": 1.5},
                }
            )
            run.write_csv()
            run.write_prometheus_final(PROM)
            run.finish_manifest(datetime(2026, 12, 6, 20, 1, tzinfo=timezone.utc), 60.0, "PASSED")
            run.close()

            self.assertTrue(os.path.isfile(run.method_md_path))
            with open(run.method_md_path, encoding="utf-8") as fh:
                method = fh.read()
            self.assertIn("GET http://iceberg-rest-server:8080/metrics", method)
            self.assertIn("merge_on_read", method)
            self.assertNotIn("secret", method)

            with open(run.run_json_path, encoding="utf-8") as fh:
                payload = json.load(fh)
            self.assertEqual(payload["verdict"], "PASSED")
            self.assertNotIn("admin_token", payload["config"])
            self.assertEqual(payload["config"]["concurrency"], 2)

            with open(run.metrics_jsonl_path, encoding="utf-8") as fh:
                lines = [json.loads(line) for line in fh if line.strip()]
            self.assertEqual(len(lines), 1)
            self.assertEqual(lines[0]["client"]["rows_total"], 100)

            with open(run.metrics_csv_path, encoding="utf-8") as fh:
                csv = fh.read()
            self.assertIn("interval_write_lock_wait_ms", csv)
            self.assertIn("9.0", csv)
            self.assertTrue(os.path.isfile(run.prometheus_final_path))
            self.assertNotIn("secret", json.dumps(public_config(config)))

            from reporter import ReportGenerator

            invariants = {
                "total_rows": {"expected": 1, "actual": 1, "pass": True},
                "active_rows": {"expected": 1, "actual": 1, "pass": True},
                "inactive_rows": {"expected": 0, "actual": 0, "pass": True},
                "duplicate_primary_keys": {"expected": 0, "actual": 0, "pass": True},
                "multiple_active_per_interval": {"expected": 0, "actual": 0, "pass": True},
                "interval_gaps": {"expected": 0, "actual": 0, "pass": True},
            }
            expected = {
                "total_fresh_rows": 1,
                "total_duplicate_rows": 0,
                "total_revision_rows": 0,
                "total_deactivation_rows": 0,
                "total_write_requests": 1,
                "successful_write_requests": 1,
                "failed_write_requests": 0,
                "total_query_requests": 1,
                "successful_query_requests": 1,
                "failed_query_requests": 0,
            }
            lat = {
                "write": {"avg": 1, "p50": 1, "p90": 1, "p95": 1, "p99": 1, "max": 1},
                "query": {"avg": 1, "p50": 1, "p95": 1, "p99": 1, "max": 1},
            }
            path = ReportGenerator(tmp).generate(
                config=config,
                duration_sec=60.0,
                expected_metrics=expected,
                latency_stats=lat,
                index_health={"pass": True, "indexes": []},
                trino_invariants=invariants,
                cross_validation={"pass": True, "total_checked": 0, "mismatches": 0},
                artifacts=run,
            )
            with open(path, encoding="utf-8") as fh:
                report = fh.read()
            self.assertIn("How this load test was run", report)
            self.assertIn("Server bottleneck timeline", report)
            self.assertIn("metrics.jsonl", report)


if __name__ == "__main__":
    unittest.main()
