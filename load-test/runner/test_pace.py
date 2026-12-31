import asyncio
import time
import unittest

from pace import RowPacer


class TestRowPacer(unittest.TestCase):
    def test_disabled_when_rate_is_zero(self):
        pacer = RowPacer(0)
        self.assertFalse(pacer.enabled)

        async def run():
            t0 = time.monotonic()
            await pacer.acquire(10_000)
            return time.monotonic() - t0

        self.assertLess(asyncio.run(run()), 0.2)

    def test_paced_acquire_waits(self):
        pacer = RowPacer(1000, burst_seconds=0.05)

        async def run():
            await pacer.acquire(50)
            t0 = time.monotonic()
            await pacer.acquire(200)
            return time.monotonic() - t0

        waited = asyncio.run(run())
        self.assertGreaterEqual(waited, 0.1)

    def test_large_batch_is_not_stuck_below_burst(self):
        pacer = RowPacer(1111, burst_seconds=2.0)

        async def run():
            t0 = time.monotonic()
            ok = await pacer.acquire(8000)
            return ok, time.monotonic() - t0

        ok, waited = asyncio.run(run())
        self.assertTrue(ok)
        self.assertLess(waited, 10.0)


if __name__ == "__main__":
    unittest.main()
