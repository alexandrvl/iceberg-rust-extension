import unittest

from replay import accepted_batch, error_code, write_action


class TestReplayClassification(unittest.TestCase):
    def test_write_action_retries_only_managed_conflict_and_buffer_full(self):
        conflict = '{"error":"conflict","message":"catalog"}'
        full = '{"error":"buffer_full","message":"retained pool"}'
        duplicate = '{"error":"duplicate_key","message":"duplicate primary key","scope":"request","row_index":1}'
        unknown = '{"error":"commit_unknown","message":"lost"}'
        self.assertEqual(write_action(200, "{}", True), "ok")
        self.assertEqual(write_action(409, conflict, True), "retry")
        self.assertEqual(write_action(429, full, True), "retry")
        self.assertEqual(write_action(409, duplicate, True), "terminal")
        self.assertEqual(write_action(409, conflict, False), "unknown")
        self.assertEqual(write_action(500, unknown, True), "unknown")
        self.assertEqual(write_action(500, "not-json", True), "unknown")
        self.assertEqual(error_code(duplicate), "duplicate_key")

    def test_not_committed_statuses_are_terminal(self):
        for status, code in (
            (503, "draining"),
            (503, "drain_aborted"),
            (504, "flush_not_committed"),
        ):
            body = f'{{"error":"{code}","message":"{code}"}}'
            self.assertEqual(write_action(status, body, True), "terminal", code)

    def test_accepted_batch_requires_every_submitted_row_to_win(self):
        self.assertTrue(accepted_batch(None, None, 4))
        self.assertTrue(accepted_batch(4, 0, 4))
        self.assertFalse(accepted_batch(3, 1, 4))
        self.assertFalse(accepted_batch(4, None, 4))


if __name__ == "__main__":
    unittest.main()
