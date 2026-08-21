import csv
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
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
            raise web.HTTPTooManyRequests(
                text="full",
                headers={
                    "X-Worker-ID": "nexusai-worker-full",
                    "X-Worker-Weight": "1.5",
                    "X-Worker-Max-Concurrent": "8",
                },
            )

        async def ready(_request):
            calls["ready"] += 1
            return web.json_response(
                {"id": 1},
                headers={
                    "X-Worker-ID": "nexusai-worker-ready",
                    "X-Worker-Weight": "2.5",
                    "X-Worker-Max-Concurrent": "16",
                },
            )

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
        with TemporaryDirectory() as directory:
            with patch.dict(
                os.environ,
                {
                    "WORKER_AUTH_TOKEN": "test-token",
                    "DISPATCHER_WORKER_RETRIES": "2",
                    "WORKER_METRICS_DIR": directory,
                },
            ):
                client = WorkerClient(pool)
                self.addAsyncCleanup(client.close)
                try:
                    result = await client.process(b"{}", "topic:0:1")
                except WorkerUnavailable as error:
                    self.fail(f"expected retry to another worker: {error}")
                await client.close()
        await pool.release(held)

        self.assertEqual({"id": 1}, result)
        self.assertEqual(1, calls["full"])
        self.assertEqual(1, calls["ready"])
        state = await pool.snapshot()
        self.assertEqual(1.5, state[first_url]["weight"])
        self.assertEqual(8, state[first_url]["max_concurrent"])
        self.assertEqual(2.5, state[second_url]["weight"])
        self.assertEqual(16, state[second_url]["max_concurrent"])

    async def test_only_successful_inference_is_recorded_for_its_worker(self):
        calls = {"full": 0, "ready": 0}

        async def full(_request):
            calls["full"] += 1
            raise web.HTTPTooManyRequests(
                text="full", headers={"X-Worker-ID": "nexusai-worker-full"}
            )

        async def ready(_request):
            calls["ready"] += 1
            return web.json_response(
                {"id": 1}, headers={"X-Worker-ID": "nexusai-worker-ready"}
            )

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

        with TemporaryDirectory() as directory:
            with patch.dict(
                os.environ,
                {
                    "WORKER_AUTH_TOKEN": "test-token",
                    "DISPATCHER_WORKER_RETRIES": "2",
                    "WORKER_METRICS_DIR": directory,
                    "DISPATCHER_ID": "dispatcher-test",
                },
            ):
                client = WorkerClient(pool)
                self.addAsyncCleanup(client.close)
                result = await client.process(b"{}", "topic:0:1")
                await client.close()

            paths = list(Path(directory).rglob("worker_calls_*.csv"))
            self.assertEqual(1, len(paths))
            path = paths[0]
            with path.open(encoding="utf-8", newline="") as file:
                rows = list(csv.DictReader(file))

        await pool.release(held)
        self.assertEqual({"id": 1}, result)
        self.assertEqual({"full": 1, "ready": 1}, calls)
        self.assertEqual(
            {
                "nexusai-worker-ready": {"worker_ip": second_url, "calls": "1"},
            },
            {
                row["worker_id"]: {"worker_ip": row["worker_ip"], "calls": row["calls"]}
                for row in rows
            },
        )

    async def test_metrics_can_be_disabled(self):
        async def ready(_request):
            return web.json_response(
                {"id": 1}, headers={"X-Worker-ID": "nexusai-worker-ready"}
            )

        server = TestServer(web.Application())
        server.app.router.add_post("/process", ready)
        await server.start_server()
        self.addAsyncCleanup(server.close)

        pool = await self.make_pool({str(server.make_url("")).rstrip("/")})
        with TemporaryDirectory() as directory:
            with patch.dict(
                os.environ,
                {
                    "WORKER_AUTH_TOKEN": "test-token",
                    "WORKER_METRICS_DIR": directory,
                    "WORKER_METRICS_ENABLED": "false",
                },
            ):
                client = WorkerClient(pool)
                self.addAsyncCleanup(client.close)
                self.assertEqual({"id": 1}, await client.process(b"{}", "topic:0:1"))
                await client.close()

            self.assertEqual([], list(Path(directory).rglob("worker_calls_*.csv")))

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
        with TemporaryDirectory() as directory:
            with patch.dict(
                os.environ,
                {
                    "WORKER_AUTH_TOKEN": "test-token",
                    "DISPATCHER_WORKER_RETRIES": "2",
                    "DISPATCHER_CIRCUIT_FAILURES": "1",
                    "WORKER_METRICS_DIR": directory,
                },
            ):
                client = WorkerClient(pool)
                self.addAsyncCleanup(client.close)
                try:
                    result = await client.process(b"{}", "topic:0:1")
                except WorkerUnavailable as error:
                    self.fail(f"expected open circuit to be skipped: {error}")
                await client.close()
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
