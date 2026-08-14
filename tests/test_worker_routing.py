import os
import unittest
from unittest.mock import patch

from aiohttp import web
from aiohttp.test_utils import TestServer

from dispatcher.worker_http import WorkerClient, WorkerUnavailable
from dispatcher.worker_pool import WorkerPool


class WorkerRoutingTest(unittest.IsolatedAsyncioTestCase):
    async def make_pool(self, urls: set[str]) -> WorkerPool:
        async def resolve(_host: str, _port: int) -> set[str]:
            return urls

        pool = WorkerPool(resolver=resolve)
        await pool.refresh_once()
        return pool

    async def test_429_retries_a_different_worker(self):
        calls = {"full": 0, "ready": 0}

        async def full(_request):
            calls["full"] += 1
            raise web.HTTPTooManyRequests(text="full")

        async def ready(_request):
            calls["ready"] += 1
            return web.json_response({"id": 1})

        first = TestServer(web.Application())
        first.app.router.add_post("/process", full)
        second = TestServer(web.Application())
        second.app.router.add_post("/process", ready)
        await first.start_server()
        await second.start_server()
        self.addAsyncCleanup(first.close)
        self.addAsyncCleanup(second.close)

        first_url = str(first.make_url("")).rstrip("/")
        second_url = str(second.make_url("")).rstrip("/")
        pool = await self.make_pool({first_url, second_url})
        held = await pool.reserve(exclude={first_url})
        with patch.dict(
            os.environ,
            {"WORKER_AUTH_TOKEN": "test-token", "DISPATCHER_WORKER_RETRIES": "2"},
        ):
            client = WorkerClient(pool)
            self.addAsyncCleanup(client.close)
            try:
                result = await client.process(b"{}", "topic:0:1")
            except WorkerUnavailable as error:
                self.fail(f"expected retry to another worker: {error}")
        await pool.release(held)

        self.assertEqual({"id": 1}, result)
        self.assertEqual(1, calls["full"])
        self.assertEqual(1, calls["ready"])

    async def test_open_circuit_does_not_hide_other_workers(self):
        async def failed(_request):
            raise web.HTTPServiceUnavailable(text="broken")

        async def ready(_request):
            return web.json_response({"id": 2})

        first = TestServer(web.Application())
        first.app.router.add_post("/process", failed)
        second = TestServer(web.Application())
        second.app.router.add_post("/process", ready)
        await first.start_server()
        await second.start_server()
        self.addAsyncCleanup(first.close)
        self.addAsyncCleanup(second.close)

        first_url = str(first.make_url("")).rstrip("/")
        second_url = str(second.make_url("")).rstrip("/")
        pool = await self.make_pool({first_url, second_url})
        held = await pool.reserve(exclude={first_url})
        with patch.dict(
            os.environ,
            {
                "WORKER_AUTH_TOKEN": "test-token",
                "DISPATCHER_WORKER_RETRIES": "2",
                "DISPATCHER_CIRCUIT_FAILURES": "1",
            },
        ):
            client = WorkerClient(pool)
            self.addAsyncCleanup(client.close)
            try:
                result = await client.process(b"{}", "topic:0:1")
            except WorkerUnavailable as error:
                self.fail(f"expected open circuit to be skipped: {error}")
        await pool.release(held)

        self.assertEqual({"id": 2}, result)
        self.assertFalse(client._circuits[first_url].allow())

    async def test_no_discovered_workers_is_retryable_failure(self):
        pool = await self.make_pool(set())
        with patch.dict(os.environ, {"WORKER_AUTH_TOKEN": "test-token"}):
            client = WorkerClient(pool)
            self.addAsyncCleanup(client.close)
            with self.assertRaises(WorkerUnavailable):
                await client.process(b"{}", "topic:0:1")


if __name__ == "__main__":
    unittest.main()
