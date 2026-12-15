"""Soak verification: one invariants statement, one batched cross-check."""

import inspect
import tempfile
import unittest
from pathlib import Path

from reporter import ReportGenerator
from verifier import (
    CHECK_NAMES,
    TestVerifier,
    compare_lookups,
    load_invariants_sql,
    score_invariants,
    verification_passed,
    verify_table_rows,
)


def _expected(total=10, active=8, inactive=2, failed=0):
    return {
        "expected_total_rows": total,
        "expected_active_rows": active,
        "expected_inactive_rows": inactive,
        "failed_write_requests": failed,
        "total_fresh_rows": active,
        "total_duplicate_rows": 0,
        "total_revision_rows": inactive,
        "total_deactivation_rows": inactive,
        "total_write_requests": 1,
        "write_attempts": 1,
        "successful_write_requests": 1,
        "total_query_requests": 0,
    }


def _rows(duplicate=0, gaps=0, total=10, active=8, inactive=2):
    actual = {
        "total_rows": total,
        "active_rows": active,
        "inactive_rows": inactive,
        "duplicate_primary_keys": duplicate,
        "multiple_active_per_interval": 0,
        "interval_gaps": gaps,
    }
    return [{"check_name": name, "actual": actual[name]} for name in CHECK_NAMES]


class _Cursor:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def execute(self, sql, params=None):
        self.calls.append((sql, params))

    def fetchall(self):
        return self.rows

    def close(self):
        return None


class _Conn:
    def __init__(self, cursor):
        self.cursor_obj = cursor

    def cursor(self):
        return self.cursor_obj

    def close(self):
        return None


class _Resp:
    def __init__(self, status, payload):
        self.status = status
        self.payload = payload

    async def json(self):
        return self.payload

    async def text(self):
        return str(self.payload)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _Session:
    def __init__(self, payload, status=200):
        self.payload = payload
        self.status = status
        self.posts = []

    def post(self, url, json=None, headers=None):
        self.posts.append({"url": url, "json": json})
        return _Resp(self.status, self.payload)


def _verifier(cursor):
    return TestVerifier(
        rest_url="http://rest",
        admin_token="admin",
        read_token="read",
        trino_host="trino",
        trino_port=8080,
        trino_user="loadtest",
        trino_catalog="iceberg",
        trino_schema="metering",
        table_name="meter_readings",
        connector=lambda: _Conn(cursor),
    )


class TestInvariants(unittest.TestCase):
    def test_one_broken_check_fails_only_that_row(self):
        checks = score_invariants(_rows(duplicate=3), _expected())
        self.assertFalse(checks["duplicate_primary_keys"]["pass"])
        self.assertEqual(checks["duplicate_primary_keys"]["actual"], 3)
        self.assertEqual(checks["duplicate_primary_keys"]["expected"], 0)
        for name in CHECK_NAMES:
            if name != "duplicate_primary_keys":
                self.assertTrue(checks[name]["pass"], name)
        self.assertEqual(list(checks), list(CHECK_NAMES))

    def test_expected_counts_come_from_the_oracle_not_the_sql(self):
        sql = load_invariants_sql("iceberg.metering.meter_readings")
        self.assertNotIn("{{table}}", sql)
        self.assertEqual(sql.count("FROM iceberg.metering.meter_readings"), 2)
        self.assertNotIn("UNION ALL", sql)
        self.assertNotIn("expected_total_rows", sql)
        for name in CHECK_NAMES:
            self.assertIn(f"'{name}'", sql)

    def test_run_executes_the_file_once(self):
        cursor = _Cursor([(name, 0 if name != "interval_gaps" else 4) for name in CHECK_NAMES])
        # total/active/inactive actuals must match the oracle or more than one row fails.
        cursor.rows = [
            ("total_rows", 10),
            ("active_rows", 8),
            ("inactive_rows", 2),
            ("duplicate_primary_keys", 0),
            ("multiple_active_per_interval", 0),
            ("interval_gaps", 4),
        ]
        verifier = _verifier(cursor)
        checks = verifier.run_trino_invariants(_expected())
        self.assertEqual(len(cursor.calls), 1)
        sql, params = cursor.calls[0]
        self.assertIsNone(params)
        self.assertIn("FROM iceberg.metering.meter_readings", sql)
        self.assertNotIn("10", sql)
        self.assertFalse(checks["interval_gaps"]["pass"])
        self.assertTrue(all(checks[name]["pass"] for name in CHECK_NAMES if name != "interval_gaps"))

    def test_failed_writes_fail_the_run(self):
        checks = score_invariants(_rows(), _expected())
        index_health = {"pass": True, "indexes": []}
        cross = {"pass": True, "total_checked": 1, "mismatches": 0}
        self.assertTrue(verification_passed(checks, _expected(), index_health, cross))
        self.assertFalse(verification_passed(checks, _expected(failed=2), index_health, cross))
        table = verify_table_rows(checks, _expected(failed=2), index_health)
        names = [row[0] for row in table]
        self.assertEqual(names[:6], list(CHECK_NAMES))
        self.assertEqual(names[6:], ["failed_write_requests", "index_health"])
        self.assertFalse(table[6][3])
        self.assertNotIn("failed_write_requests", checks)
        self.assertNotIn("index_health", checks)


class TestCrossCheck(unittest.IsolatedAsyncioTestCase):
    async def test_one_trino_query_and_one_rest_query(self):
        ids = ["ok-1", "o'hare"]
        cursor = _Cursor(
            [
                ("ok-1", "s1", 1.25, "VALID", True),
                ("o'hare", "s2", 2.0, "EST", False),
            ]
        )
        session = _Session(
            {
                "rows": [
                    {"interval_id": "ok-1", "surrogate_key": "s1", "value": 1.25, "status": "VALID", "active": True},
                    {"interval_id": "o'hare", "surrogate_key": "s2", "value": 2, "status": "EST", "active": False},
                ]
            }
        )
        samples = {iid: {} for iid in ids}
        result = await _verifier(cursor).cross_validate_lookups(session, samples, max_samples=200)
        self.assertEqual(len(cursor.calls), 1)
        self.assertEqual(len(session.posts), 1)
        sql, params = cursor.calls[0]
        self.assertIn("UNNEST(?)", sql)
        self.assertNotIn("o'hare", sql)
        self.assertNotIn("ok-1", sql)
        self.assertEqual(params, [ids])
        self.assertEqual(session.posts[0]["json"]["keys"], ids)
        self.assertEqual(session.posts[0]["json"]["column"], "interval_id")
        self.assertTrue(result["pass"])
        self.assertEqual(result["total_checked"], 2)
        self.assertEqual(result["mismatches"], 0)

    async def test_one_id_mismatch_does_not_add_queries(self):
        cursor = _Cursor(
            [
                ("a", "s1", 1.0, "VALID", True),
                ("b", "s2", 1.0, "VALID", True),
            ]
        )
        session = _Session(
            {
                "rows": [
                    {"interval_id": "a", "surrogate_key": "s1", "value": 1.0, "status": "VALID", "active": True},
                    {"interval_id": "b", "surrogate_key": "other", "value": 1.0, "status": "VALID", "active": True},
                ]
            }
        )
        result = await _verifier(cursor).cross_validate_lookups(session, {"a": {}, "b": {}}, max_samples=200)
        self.assertEqual(len(cursor.calls), 1)
        self.assertEqual(len(session.posts), 1)
        self.assertEqual(result["mismatches"], 1)
        self.assertFalse(result["pass"])
        self.assertEqual(result["total_checked"], 2)

    def test_compare_groups_rows_by_interval(self):
        ids = ["a"]
        trino = [("a", "s1", 1.0, "VALID", True), ("a", "s2", 2.0, "VALID", False)]
        rest = [
            {"interval_id": "a", "surrogate_key": "s2", "value": 2.0, "status": "VALID", "active": False},
            {"interval_id": "a", "surrogate_key": "s1", "value": 1.0, "status": "VALID", "active": True},
        ]
        self.assertTrue(compare_lookups(ids, trino, rest)["pass"])


class TestReportNames(unittest.TestCase):
    def test_six_report_names_are_unchanged(self):
        src = inspect.getsource(ReportGenerator.generate)
        for name in CHECK_NAMES:
            self.assertIn(f"trino_invariants['{name}']", src)
        checks = score_invariants(_rows(), _expected())
        latency = {stat: 0.0 for stat in ("avg", "p50", "p90", "p95", "p99", "max")}
        with tempfile.TemporaryDirectory() as tmp:
            path = ReportGenerator(tmp).generate(
                config={
                    "simulated_customers": 1,
                    "duration_str": "1m",
                    "concurrency": 1,
                    "min_batch_size": 1,
                    "max_batch_size": 1,
                    "duplicate_rate": 0.0,
                    "revision_rate": 0.0,
                    "dynamic_indexes": False,
                    "table_ns": "metering",
                    "table_name": "meter_readings",
                    "rest_url": "http://rest",
                    "duration_sec": 60,
                },
                duration_sec=1.0,
                expected_metrics=_expected(),
                latency_stats={"write": dict(latency), "query": dict(latency)},
                index_health={"pass": True, "indexes": []},
                trino_invariants=checks,
                cross_validation={"total_checked": 2, "mismatches": 0, "pass": True},
            )
            text = Path(path).read_text(encoding="utf-8")
        for label in (
            "Zero Data Loss (Total Rows)",
            "Active Readings Count",
            "Inactive Historical Readings",
            "Duplicate Surrogate Keys",
            "Multiple Active per Interval",
            "Zero 15-Minute Interval Gaps",
        ):
            self.assertIn(label, text)


if __name__ == "__main__":
    unittest.main()
