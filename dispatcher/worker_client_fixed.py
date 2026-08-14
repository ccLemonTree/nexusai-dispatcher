"""Worker client with fixed retry and circuit breaker logic."""
from __future__ import annotations

import asyncio
import logging
import os
from typing import TYPE_CHECKING

import aiohttp

if TYPE_CHECKING:
    from dispatcher.registry import WorkerRegistry

logger = logging.getLogger(__name__)


class WorkerUnavailable(Exception):
    """All workers unavailable or circuit breakers open."""


class WorkerRejected(Exception):
    """Worker rejected request (4xx error)."""

    def __init__(self, status: int, detail: str):
        self.status = status
        self.detail = detail
        super().__init__(f"HTTP {status}: {detail}")


class CircuitBreaker:
    """Simple circuit breaker for a single worker."""

    def __init__(self, failure_threshold: int = 3, cooldown: float = 30.0):
        self._failure_threshold = failure_threshold
        self._cooldown = cooldown
        self._failures = 0
        self._opened_at: float | None = None

    def allow(self) -> bool:
        """Check if requests are allowed."""
        if self._opened_at is None:
            return True

        import time
        if time.monotonic() - self._opened_at >= self._cooldown:
            # Cooldown expired, close circuit
            self._opened_at = None
            self._failures = 0
            return True

        return False

    def succeeded(self) -> None:
        """Record successful request."""
        self._failures = 0
        self._opened_at = None

    def failed(self) -> None:
        """Record failed request."""
        self._failures += 1
        if self._failures >= self._failure_threshold:
            import time
            self._opened_at = time.monotonic()
            logger.warning(
                "Circuit breaker opened failures=%d", self._failures
            )


class WorkerClient:
    """
    HTTP client for dispatching tasks to workers.
    Uses registry for dynamic worker selection with least-connections scheduling.
    """

    def __init__(
        self,
        registry: WorkerRegistry,
        timeout: int = 60,
        retries: int = 3,
        retry_backoff: float = 0.2,
        failure_threshold: int = 3,
        cooldown: float = 30.0,
    ):
        self.registry = registry
        self.timeout = timeout
        self.retries = retries
        self.retry_backoff = retry_backoff
        self._failure_threshold = failure_threshold
        self._cooldown = cooldown

        self.token = os.getenv("WORKER_AUTH_TOKEN", "")
        self._session: aiohttp.ClientSession | None = None
        self._circuits: dict[str, CircuitBreaker] = {}
        self._circuits_lock = asyncio.Lock()

    async def start(self) -> None:
        """Initialize HTTP session."""
        if self._session is None:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.timeout),
            )

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _get_or_create_circuit(self, url: str) -> CircuitBreaker:
        """Get existing circuit breaker or create new one for this URL."""
        async with self._circuits_lock:
            if url not in self._circuits:
                self._circuits[url] = CircuitBreaker(
                    self._failure_threshold, self._cooldown
                )
            return self._circuits[url]

    async def _select_healthy_worker(self, exclude: set[str] | None = None) -> tuple[str, CircuitBreaker] | None:
        """
        Select least-loaded worker that is not in exclude set and has open circuit.
        Returns (url, circuit) or None if no healthy workers available.
        """
        if exclude is None:
            exclude = set()

        # Try up to 5 candidates to find a healthy one
        for _ in range(5):
            url = self.registry.select_least_loaded()
            if url is None or url in exclude:
                return None

            circuit = await self._get_or_create_circuit(url)
            if circuit.allow():
                return url, circuit

            # Circuit open, exclude and try next
            exclude.add(url)

        return None

    async def process(self, raw: bytes, task_id: str) -> dict:
        await self.start()
        headers = {"Content-Type": "application/json", "X-Task-ID": task_id}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"

        last_error: Exception | None = None
        tried_workers: set[str] = set()

        for attempt in range(1, self.retries + 1):
            # Select healthy worker, excluding already-tried ones
            result = await self._select_healthy_worker(exclude=tried_workers)
            if result is None:
                raise WorkerUnavailable(
                    f"no healthy workers available (tried {len(tried_workers)} workers)"
                ) from last_error

            url, circuit = result
            tried_workers.add(url)

            # Increment in_flight before sending
            self.registry.increment_in_flight(url)

            try:
                assert self._session is not None
                async with self._session.post(
                    f"{url}/process", data=raw, headers=headers
                ) as response:
                    if response.status == 200:
                        result_data = await response.json(content_type=None)
                        if not isinstance(result_data, dict):
                            raise WorkerUnavailable("worker returned a non-object result")
                        circuit.succeeded()
                        self.registry.record_success(url)
                        return result_data

                    connection = response.connection
                    detail = (await response.text())[:200]
                    if connection is not None:
                        connection.close()

                    worker_state = response.headers.get("X-Worker-State", "")
                    if response.status == 429 or (
                        response.status == 503 and worker_state == "draining"
                    ):
                        # Capacity rejected: don't count as circuit failure
                        # Will retry with different worker in next attempt
                        last_error = WorkerUnavailable(
                            f"worker at capacity HTTP {response.status}: {detail}"
                        )
                        logger.info(
                            "Worker at capacity, will try another task_id=%s attempt=%s/%s url=%s",
                            task_id,
                            attempt,
                            self.retries,
                            url,
                        )
                        continue

                    if response.status in {400, 413, 415, 422}:
                        circuit.succeeded()
                        self.registry.record_error(url)
                        raise WorkerRejected(response.status, detail)

                    raise WorkerUnavailable(
                        f"worker returned HTTP {response.status}: {detail}"
                    )

            except WorkerRejected:
                raise
            except (
                aiohttp.ClientError,
                asyncio.TimeoutError,
                ValueError,
                WorkerUnavailable,
            ) as error:
                last_error = error
                circuit.failed()
                self.registry.record_error(url)
                logger.warning(
                    "Worker request failed task_id=%s attempt=%s/%s url=%s: %s",
                    task_id,
                    attempt,
                    self.retries,
                    url,
                    error,
                )
                if attempt < self.retries:
                    await asyncio.sleep(
                        min(self.retry_backoff * (2 ** (attempt - 1)), 1.0)
                    )
            finally:
                # Always decrement in_flight
                self.registry.decrement_in_flight(url)

        raise WorkerUnavailable(
            f"all worker attempts failed for {task_id} (tried {len(tried_workers)} workers)"
        ) from last_error
