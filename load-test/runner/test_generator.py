"""Revision identity: lookup by interval_id, deactivate old surrogate_key, insert successor."""

import unittest

from generator import (
    SmartMeterDataGenerator,
    choose_successor,
    is_active_flag,
    make_interval_id,
    make_surrogate_key,
    previous_active_rows,
)


class TestRevisionIdentity(unittest.TestCase):
    def test_surrogate_changes_when_value_or_status_changes(self):
        eic, start, rtype = "10Y-CUSTOMER-0000001", "2026-12-05T00:00:00", "ACTIVE_IMPORT"
        est = make_surrogate_key(eic, start, rtype, 1.0, "ESTIMATED")
        self.assertEqual(est, make_surrogate_key(eic, start, rtype, 1.0, "ESTIMATED"))
        self.assertNotEqual(est, make_surrogate_key(eic, start, rtype, 1.1, "ESTIMATED"))
        self.assertNotEqual(est, make_surrogate_key(eic, start, rtype, 1.0, "VALIDATED"))
        self.assertEqual(make_interval_id(eic, start, rtype), make_interval_id(eic, start, rtype))

    def test_successor_always_changes_the_primary_key(self):
        eic, start, rtype = "10Y-CUSTOMER-0000001", "2026-12-05T00:00:00", "ACTIVE_IMPORT"
        for status in ("ESTIMATED", "VALIDATED"):
            for _ in range(40):
                new_val, new_status = choose_successor(10.0, status)
                prev = make_surrogate_key(eic, start, rtype, 10.0, status)
                nxt = make_surrogate_key(eic, start, rtype, new_val, new_status)
                self.assertNotEqual(prev, nxt, f"successor {new_val} {new_status} collided with {status}")

    def test_lookup_miss_still_deactivates_local_surrogate(self):
        local = {
            "surrogate_key": "sk-local",
            "value": 3.5,
            "status": "VALIDATED",
        }
        rows = previous_active_rows("iid-1", query_rows=[], local=local)
        self.assertEqual([r["surrogate_key"] for r in rows], ["sk-local"])
        self.assertTrue(is_active_flag(rows[0]["active"]))

    def test_stale_query_active_does_not_replace_local_surrogate(self):
        local = {"surrogate_key": "sk-local", "value": 1.0, "status": "ESTIMATED"}
        query = [
            {"surrogate_key": "sk-old", "interval_id": "iid-1", "value": 0.5, "status": "ESTIMATED", "active": True},
            {"surrogate_key": "sk-dead", "interval_id": "iid-1", "value": 0.4, "status": "ESTIMATED", "active": False},
            {"surrogate_key": "other", "interval_id": "iid-2", "value": 9.0, "status": "VALIDATED", "active": True},
        ]
        rows = previous_active_rows("iid-1", query, local)
        self.assertEqual([r["surrogate_key"] for r in rows], ["sk-local"])

    def test_query_confirms_local_surrogate(self):
        local = {"surrogate_key": "sk-local", "value": 1.0, "status": "ESTIMATED"}
        query = [
            {"surrogate_key": "sk-local", "interval_id": "iid-1", "value": 1.25, "status": "VALIDATED", "active": True},
        ]
        rows = previous_active_rows("iid-1", query, local)
        self.assertEqual(rows[0]["surrogate_key"], "sk-local")
        self.assertEqual(rows[0]["value"], 1.25)
        self.assertEqual(rows[0]["status"], "VALIDATED")

    def test_allocate_surrogate_bumps_value_when_the_historical_key_returns(self):
        gen = SmartMeterDataGenerator(0, 1, 10)
        eic, start, rtype = "10Y-CUSTOMER-0000001", "2026-12-05T00:00:00", "ACTIVE_IMPORT"
        first = make_surrogate_key(eic, start, rtype, 1.0, "ESTIMATED")
        gen.used_surrogates.add(first)
        val, status, sk = gen.allocate_surrogate(eic, start, rtype, 1.0, "ESTIMATED")
        self.assertEqual(status, "ESTIMATED")
        self.assertEqual(val, 1.0001)
        self.assertNotEqual(sk, first)
        self.assertIn(sk, gen.used_surrogates)
        # A chain of revisions never reuses a key, including the immediate predecessor.
        seen = {first, sk}
        prev_val, prev_status = val, status
        for _ in range(30):
            cand_val, cand_status = choose_successor(prev_val, prev_status)
            prev_val, prev_status, nxt = gen.allocate_surrogate(eic, start, rtype, cand_val, cand_status)
            self.assertNotIn(nxt, seen)
            seen.add(nxt)

    def test_active_flag_accepts_json_variants(self):
        self.assertTrue(is_active_flag(True))
        self.assertTrue(is_active_flag("true"))
        self.assertFalse(is_active_flag(False))
        self.assertFalse(is_active_flag("false"))
        self.assertFalse(is_active_flag(None))


if __name__ == "__main__":
    unittest.main()
