import asyncio
import unittest
from unittest.mock import AsyncMock, Mock

from aiohttp import web
from aiohttp.test_utils import TestServer

from dispatcher.worker_client_fixed import (
    CircuitBreaker,
    WorkerClient,
    WorkerUnavailable,
)


class MockRegistry:
    """Mock WorkerRegistry for testing."""

    def __init__(self, workers: list[str]):
        self.workers = workers
        self.index = 0
        self.in_flight_counts = {w: 0 for w in workers}
        self.success_counts = {w: 0 for w in workers}
        self.error_counts = {w: 0 for w in workers}

    def select_least_loaded(self) -> str | None:
        """Return workers in round-robin order for testing."""
        if not self.workers:
            return None
        worker = self.workers[self.index % len(self.workers)]
        self.index += 1
        return worker

    def increment_in_flight(self, addr: str) -> None:
        self.in_flight_counts[addr] += 1

    def decrement_in_flight(self, addr: str) -> None:
        self.in_flight_counts[addr] -= 1

    def record_success(self, addr: str) -> None:
        self.success_counts[addr] += 1

    def record_error(self, addr: str) -> None:
        self.error_counts[addr] += 1


class CircuitBreakerTest(unittest.TestCase):
    def test_circuit_allows_when_closed(self):
        breaker = CircuitBreaker(failure_threshold=3, cooldown=30)
        self.assertTrue(breaker.allow())

    def test_circuit_opens_after_threshold_failures(self):
        breaker = CircuitBreaker(failure_threshold=2, cooldown=30)
        breaker.failed()
        self.assertTrue(breaker.allow())  # Still below threshold
        breaker.failed()
        self.assertFalse(breaker.allow())  # Opened

    def test_circuit_closes_after_cooldown(self):
        import time
        breaker = CircuitBreaker(failure_threshold=1, cooldown=0.1)
        breaker.failed()
        self.assertFalse(breaker.allow())
        time.sleep(0.15)
        self.assertTrue(breaker.allow())  # Cooldown expired

    def test_success_resets_failures(self):
        breaker = CircuitBreaker(failure_threshold=3, cooldown=30)
        breaker.failed()
        breaker.failed()
        breaker.succeeded()
        self.assertTrue(breaker.allow())


class WorkerClientTest(unittest.IsolatedAsyncioTestCase):
    async def test_429_retries_next_worker_without_opening_circuit(self):
        """Test that 429 response tries next worker and doesn't open circuit."""
        calls = {"first": 0, "second": 0}

        async def capacity(_request):
            calls["first"] += 1
            raise web.HTTPTooManyRequests(text="full")

        async def success(_request):
            calls["second"] += 1
            return web.json_response({"id": 1})

        first = TestServer(web.Application())
        first.app.router.add_post("/process", capacity)
        second = TestServer(web.Application())
        second.app.router.add_post("/process", success)
        await first.start_server()
        await second.start_server()
        self.addAsyncCleanup(first.close)
        self.addAsyncCleanup(second.close)

        first_url = str(first.make_url("")).rstrip("/")
        second_url = str(second.make_url("")).rstrip("/")
        registry = MockRegistry([first_url, second_url])

        client = WorkerClient(
            registry=registry,
            timeout=5,
            retries=3,
            failure_threshold=1,
        )
        self.addAsyncCleanup(client.close)

        result = await client.process(b"{}", "task-1")
        self.assertEqual({"id": 1}, result)
        self.assertEqual(1, calls["first"])  # First worker tried
        self.assertEqual(1, calls["second"])  # Second worker succeeded

        # Circuit should still be closed for first worker
        circuit = await client._get_or_create_circuit(first_url)
        self.assertTrue(circuit.allow())

    async def test_unmarked_503_opens_circuit(self):
        """Test that 503 without X-Worker-State counts as infrastructure failure."""
        async def unavailable(_request):
            raise web.HTTPServiceUnavailable(text="no ready endpoints")

        server = TestServer(web.Application())
        server.app.router.add_post("/process", unavailable)
        await server.start_server()
        self.addAsyncCleanup(server.close)

        url = str(server.make_url("")).rstrip("/")
        registry = MockRegistry([url])

        client = WorkerClient(
            registry=registry,
            timeout=5,
            retries=1,
            failure_threshold=1,
        )
        self.addAsyncCleanup(client.close)

        with self.assertRaises(WorkerUnavailable):
            await client.process(b"{}", "task-1")

        # Circuit should be open
        circuit = await client._get_or_create_circuit(url)
        self.assertFalse(circuit.allow())

    async def test_multiple_workers_tried_when_first_fails(self):
        """Test that client tries multiple workers when first ones fail."""
        async def fail(_request):
            raise web.HTTPInternalServerError(text="error")

        async def success(_request):
            return web.json_response({"id": 1})

        first = TestServer(web.Application())
        first.app.router.add_post("/process", fail)
        second = TestServer(web.Application())
        second.app.router.add_post("/process", fail)
        third = TestServer(web.Application())
        third.app.router.add_post("/process", success)

        await first.start_server()
        await second.start_server()
        await third.start_server()
        self.addAsyncCleanup(first.close)
        self.addAsyncCleanup(second.close)
        self.addAsyncCleanup(third.close)

        first_url = str(first.make_url("")).rstrip("/")
        second_url = str(second.make_url("")).rstrip("/")
        third_url = str(third.make_url("")).rstrip("/")
        registry = MockRegistry([first_url, second_url, third_url])

        client = WorkerClient(
            registry=registry,
            timeout=5,
            retries=3,
            failure_threshold=1,
        )
        self.addAsyncCleanup(client.close)

        result = await client.process(b"{}", "task-1")
        self.assertEqual({"id": 1}, result)
        self.assertEqual(1, registry.success_counts[third_url])
        self.assertEqual(1, registry.error_counts[first_url])
        self.assertEqual(1, registry.error_counts[second_url])

    async def test_in_flight_tracking(self):
        """Test that in_flight is incremented before request and decremented in finally."""
        async def slow_success(_request):
            await asyncio.sleep(0.1)
            return web.json_response({"id": 1})

        server = TestServer(web.Application())
        server.app.router.add_post("/process", slow_success)
        await server.start_server()
        self.addAsyncCleanup(server.close)

        url = str(server.make_url("")).rstrip("/")
        registry = MockRegistry([url])

        client = WorkerClient(
            registry=registry,
            timeout=5,
            retries=1,
        )
        self.addAsyncCleanup(client.close)

        # Start request
        task = asyncio.create_task(client.process(b"{}", "task-1"))
        await asyncio.sleep(0.05)  # Let request start

        # in_flight should be 1
        self.assertEqual(1, registry.in_flight_counts[url])

        await task
        # in_flight should be back to 0
        self.assertEqual(0, registry.in_flight_counts[url])


if __name__ == "__main__":
    unittest.main()
