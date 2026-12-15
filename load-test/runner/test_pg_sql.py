"""SQL builders for the Postgres soak. No server required."""

import unittest

from pg_sql import create_index_sql, insert_sql, lookup_sql, parse_insert_count, pg_write_action, quote_literal


def _row(**overrides):
    row = {
        "surrogate_key": "abc",
        "interval_id": "10Y#2026-12-05T00:00:00#ACTIVE_IMPORT",
        "eic_code": "10Y-CUSTOMER-0000001",
        "interval_start": "2026-12-05T00:00:00",
        "interval_end": "2026-12-05T00:15:00",
        "reading_type": "ACTIVE_IMPORT",
        "value": 1.5,
        "status": "ESTIMATED",
        "active": True,
        "received_at": "2026-12-05T00:00:01",
    }
    row.update(overrides)
    return row


class TestPgSql(unittest.TestCase):
    def test_quotes_and_timestamps(self):
        self.assertEqual(quote_literal("a'b"), "'a''b'")
        sql = insert_sql("metering.meter_readings", [_row(status="O'Brien", active=False, value=10)])
        self.assertIn("INSERT INTO metering.meter_readings", sql)
        self.assertIn("TIMESTAMP '2026-12-05 00:00:00'", sql)
        self.assertIn("'10Y#2026-12-05T00:00:00#ACTIVE_IMPORT'", sql)
        self.assertIn("'O''Brien'", sql)
        self.assertIn("false", sql)
        self.assertIn(", 10,", sql)

    def test_lookup_and_index(self):
        sql = lookup_sql("metering.meter_readings", "interval_id", ["a'b", "c"])
        self.assertIn("WHERE interval_id IN ('a''b', 'c')", sql)
        created = create_index_sql(
            "metering",
            "meter_readings",
            {
                "name": "idx_interval_id",
                "column": "interval_id",
                "buckets": 8,
                "strategy": "aligned",
                "included": ["surrogate_key", "value", "status", "active"],
            },
        )
        self.assertIn("CREATE INDEX IF NOT EXISTS idx_interval_id ON metering.meter_readings (interval_id)", created)
        self.assertIn("INCLUDE (surrogate_key, value, status, active)", created)
        self.assertIn("strategy = 'aligned'", created)
        self.assertIn("buckets = 8", created)

    def test_rejects_unsafe_names_and_timestamps(self):
        with self.assertRaises(ValueError):
            create_index_sql("metering", "meter_readings", {"name": "idx;drop", "column": "id"})
        with self.assertRaises(ValueError):
            insert_sql("metering.meter_readings", [_row(interval_start="not-a-time")])

    def test_insert_tag_and_retry_class(self):
        self.assertEqual(parse_insert_count("INSERT 0 12"), 12)
        self.assertIsNone(parse_insert_count("SELECT 1"))
        self.assertEqual(pg_write_action("40001", "catalog commit conflict"), "retry")
        self.assertEqual(pg_write_action("XX000", "External error: CatalogCommitConflicts => commit conflict"), "retry")
        self.assertEqual(pg_write_action("40001", "binding_changed"), "terminal")
        self.assertEqual(pg_write_action("23505", "duplicate_key"), "terminal")
        self.assertEqual(pg_write_action("XX000", "commit_state_unknown"), "unknown")
        self.assertEqual(pg_write_action("XX000", "commit_unknown: commit conflict: lost"), "unknown")
        self.assertEqual(pg_write_action("40001", "commit conflict: commit_state_unknown"), "unknown")
        self.assertEqual(pg_write_action(None, "connection reset"), "unknown")


if __name__ == "__main__":
    unittest.main()
