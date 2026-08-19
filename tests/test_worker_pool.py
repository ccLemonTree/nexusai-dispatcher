import os
import unittest
from unittest.mock import patch

from dispatcher.worker_pool import WorkerPool


class WorkerPoolTest(unittest.IsolatedAsyncioTestCase):
    def test_static_worker_endpoint_requires_explicit_port(self):
        with patch.dict(os.environ, {"WORKER_ENDPOINTS": "http://worker-1"}):
            with self.assertRaisesRegex(ValueError, "invalid WORKER_ENDPOINTS"):
                WorkerPool()

    async def test_static_worker_endpoints_skip_dns_discovery(self):
        async def resolve(_host: str, _port: int) -> set[str]:
            raise AssertionError("static endpoints must not use DNS")

        with patch.dict(
            os.environ,
            {
                "WORKER_ENDPOINTS": (
                    "http://10.0.0.11:8081, http://10.0.0.11:8082,"
                    "http://10.0.0.12:8081"
                )
            },
        ):
            pool = WorkerPool(resolver=resolve)
            await pool.refresh_once()

        self.assertEqual(
            {
                "http://10.0.0.11:8081",
                "http://10.0.0.11:8082",
                "http://10.0.0.12:8081",
            },
            set(await pool.snapshot()),
        )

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

    async def test_equal_load_workers_round_robin(self):
        async def resolve(_host: str, _port: int) -> set[str]:
            return {
                "http://worker-1:8080",
                "http://worker-2:8080",
                "http://worker-3:8080",
            }

        pool = WorkerPool(resolver=resolve)
        await pool.refresh_once()
        selected = []
        for _ in range(3):
            url = await pool.reserve()
            selected.append(url)
            await pool.release(url)

        self.assertEqual(3, len(set(selected)))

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
