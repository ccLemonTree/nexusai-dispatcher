import os
import unittest
from unittest.mock import patch

from aiohttp import web
from aiohttp.test_utils import TestServer

from dispatcher.worker_client import CircuitBreaker, WorkerClient, WorkerUnavailable


class CircuitBreakerTest(unittest.TestCase):
    def test_capacity_rejection_does_not_open_circuit(self):
        breaker = CircuitBreaker(failure_threshold=1, cooldown=30)

        breaker.capacity_rejected()

        self.assertTrue(breaker.allow(now=0))

    def test_infrastructure_failures_open_then_half_open_circuit(self):
        breaker = CircuitBreaker(failure_threshold=2, cooldown=30)

        breaker.failed(now=0)
        breaker.failed(now=1)

        self.assertFalse(breaker.allow(now=29))
        self.assertTrue(breaker.allow(now=31))
        self.assertFalse(breaker.allow(now=31))

        breaker.succeeded()
        self.assertTrue(breaker.allow(now=31))


class WorkerClientTest(unittest.IsolatedAsyncioTestCase):
    async def test_capacity_response_retries_next_target_without_opening_circuit(self):
        calls = 0

        async def capacity(_request):
            nonlocal calls
            calls += 1
            raise web.HTTPTooManyRequests(text="full")

        async def success(_request):
            return web.json_response({"id": 1})

        first = TestServer(web.Application())
        first.app.router.add_post("/process", capacity)
        second = TestServer(web.Application())
        second.app.router.add_post("/process", success)
        await first.start_server()
        await second.start_server()
        self.addAsyncCleanup(first.close)
        self.addAsyncCleanup(second.close)

        with patch.dict(
            os.environ,
            {
                "DISPATCHER_WORKER_URLS": f"{first.make_url('')},{second.make_url('')}",
                "DISPATCHER_WORKER_RETRIES": "2",
                "DISPATCHER_CIRCUIT_FAILURES": "1",
                "WORKER_AUTH_TOKEN": "test-token",
            },
        ):
            client = WorkerClient()
            self.addAsyncCleanup(client.close)
            result = await client.process(b"{}", "topic:0:1")
            self.assertEqual({"id": 1}, result)

            await client.process(b"{}", "topic:0:2")
            self.assertEqual(2, calls)

    async def test_unmarked_service_503_counts_as_infrastructure_failure(self):
        async def unavailable(_request):
            raise web.HTTPServiceUnavailable(text="no ready endpoints")

        server = TestServer(web.Application())
        server.app.router.add_post("/process", unavailable)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        url = str(server.make_url("")).rstrip("/")

        with patch.dict(
            os.environ,
            {
                "DISPATCHER_WORKER_URLS": url,
                "DISPATCHER_WORKER_RETRIES": "1",
                "DISPATCHER_CIRCUIT_FAILURES": "1",
                "WORKER_AUTH_TOKEN": "test-token",
            },
        ):
            client = WorkerClient()
            self.addAsyncCleanup(client.close)
            with self.assertRaises(WorkerUnavailable):
                await client.process(b"{}", "topic:0:1")

            self.assertFalse(client._circuits[url].allow())


if __name__ == "__main__":
    unittest.main()
