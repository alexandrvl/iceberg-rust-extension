"""Init creates a missing meter_readings table and does not upgrade an existing v2 table."""

import unittest

from catalog_init import format_version_of, init_action, snapshot_count


def _table(version: int, snapshots: int) -> dict:
    return {"metadata": {"format-version": version, "snapshots": [{}] * snapshots}}


class TestCatalogInit(unittest.TestCase):
    def test_missing_table_is_created(self):
        self.assertEqual(init_action(None), "create")

    def test_v2_table_with_a_snapshot_is_left_alone(self):
        doc = _table(2, 3)
        self.assertEqual(init_action(doc), "leave")
        self.assertEqual(format_version_of(doc), 2)
        self.assertEqual(snapshot_count(doc), 3)

    def test_existing_v3_table_is_left_alone(self):
        doc = _table(3, 1)
        self.assertEqual(init_action(doc), "leave")
        self.assertEqual(format_version_of(doc), 3)

    def test_bare_metadata_document(self):
        doc = {"format-version": 2, "snapshots": []}
        self.assertEqual(format_version_of(doc), 2)
        self.assertEqual(snapshot_count(doc), 0)
        self.assertEqual(init_action(doc), "leave")


if __name__ == "__main__":
    unittest.main()
