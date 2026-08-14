import unittest

from dispatcher.worker_pool import WorkerPool


class WorkerPoolTest(unittest.IsolatedAsyncioTestCase):
    async def test_refresh_adds_new_workers_and_retires_removed_busy_worker(self):
        discovered = {"http://worker-1:8080", "http://worker-2:8080"}

        async def resolve(_host: str, _port: int) -> set[str]:
            return set(discovered)

        pool = WorkerPool(resolver=resolve)
        await pool.refresh_once()
        first = await pool.reserve()
        self.assertIsNotNone(first)
        discovered.remove(first)
        await pool.refresh_once()

        self.assertNotEqual(first, await pool.reserve())
        self.assertIn(first, await pool.snapshot())
        await pool.release(first)
        self.assertNotIn(first, await pool.snapshot())

    async def test_reserve_is_atomic_and_honors_exclusions(self):
        async def resolve(_host: str, _port: int) -> set[str]:
            return {"http://worker-1:8080", "http://worker-2:8080"}

        pool = WorkerPool(resolver=resolve)
        await pool.refresh_once()
        first = await pool.reserve()
        second = await pool.reserve(exclude={first})

        self.assertNotEqual(first, second)
        state = await pool.snapshot()
        self.assertEqual(1, state[first]["in_flight"])
        self.assertEqual(1, state[second]["in_flight"])

    async def test_dns_failure_preserves_last_known_workers(self):
        should_fail = False

        async def resolve(_host: str, _port: int) -> set[str]:
            if should_fail:
                raise OSError("dns unavailable")
            return {"http://worker-1:8080"}

        pool = WorkerPool(resolver=resolve)
        await pool.refresh_once()
        should_fail = True

        with self.assertLogs("dispatcher.worker_pool", level="WARNING"):
            await pool.refresh_once()

        self.assertIn("http://worker-1:8080", await pool.snapshot())


if __name__ == "__main__":
    unittest.main()
