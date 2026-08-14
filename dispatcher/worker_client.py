from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import TYPE_CHECKING

import aiohttp

if TYPE_CHECKING:
    from dispatcher.registry import WorkerRegistry

logger = logging.getLogger(__name__)


class WorkerUnavailable(RuntimeError):
    pass


class WorkerRejected(RuntimeError):
    def __init__(self, status: int, detail: str) -> None:
        self.status = status
        self.detail = detail
        super().__init__(f"worker returned HTTP {status}: {detail}")


class CircuitBreaker:
    def __init__(self, failure_threshold: int, cooldown: float) -> None:
        self.failure_threshold = max(1, failure_threshold)
        self.cooldown = max(0.0, cooldown)
        self.failures = 0
        self.open_until = 0.0
        self.probe_in_flight = False

    def allow(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        if not self.open_until:
            return True
        if now < self.open_until or self.probe_in_flight:
            return False
        self.probe_in_flight = True
        return True

    def succeeded(self) -> None:
        self.failures = 0
        self.open_until = 0.0
        self.probe_in_flight = False

    def capacity_rejected(self) -> None:
        # A capacity response proves the endpoint is alive; it is not a fault.
        self.succeeded()

    def failed(self, now: float | None = None) -> None:
        now = time.monotonic() if now is None else now
        self.probe_in_flight = False
        self.failures += 1
        if self.failures >= self.failure_threshold:
            self.open_until = now + self.cooldown


class WorkerClient:
    def __init__(self, registry: WorkerRegistry) -> None:
        self.registry = registry
        self.retries = max(1, int(os.getenv("DISPATCHER_WORKER_RETRIES", "3")))
        self.timeout = float(os.getenv("DISPATCHER_WORKER_TIMEOUT", "60"))
        self.retry_backoff = max(
            0.0, float(os.getenv("DISPATCHER_WORKER_RETRY_BACKOFF", "0.2"))
        )
        failure_threshold = int(os.getenv("DISPATCHER_CIRCUIT_FAILURES", "3"))
        cooldown = float(os.getenv("DISPATCHER_CIRCUIT_COOLDOWN", "30"))
        self.token = os.environ["WORKER_AUTH_TOKEN"]
        if not self.token:
            raise ValueError("WORKER_AUTH_TOKEN must not be empty")
        self._circuits: dict[str, CircuitBreaker] = {}
        self._circuits_lock = asyncio.Lock()
        self._session: aiohttp.ClientSession | None = None
        self._failure_threshold = failure_threshold
        self._cooldown = cooldown

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(ttl_dns_cache=10),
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

    def _next_available_url(self) -> str | None:
        """
        Select worker with minimum in_flight tasks (least-connections).
        Returns None if no workers available or all circuits are open.
        """
        url = self.registry.select_least_loaded()
        if url is None:
            return None

        # Check if circuit allows request
        circuit = self._circuits.get(url)
        if circuit is not None and not circuit.allow():
            logger.warning("Selected worker circuit is open url=%s", url)
            return None

        return url

    async def process(self, raw: bytes, task_id: str) -> dict:
        await self.start()
        headers = {"Content-Type": "application/json", "X-Task-ID": task_id}
        headers["Authorization"] = f"Bearer {self.token}"

        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            url = self._next_available_url()
            if url is None:
                raise WorkerUnavailable("no workers available or all circuits open") from last_error

            circuit = await self._get_or_create_circuit(url)

            # Increment in_flight before sending
            self.registry.increment_in_flight(url)

            try:
                assert self._session is not None
                async with self._session.post(
                    f"{url}/process", data=raw, headers=headers
                ) as response:
                    if response.status == 200:
                        result = await response.json(content_type=None)
                        if not isinstance(result, dict):
                            raise WorkerUnavailable("worker returned a non-object result")
                        circuit.succeeded()
                        self.registry.record_success(url)
                        return result

                    connection = response.connection
                    detail = (await response.text())[:200]
                    if connection is not None:
                        connection.close()
                    worker_state = response.headers.get("X-Worker-State", "")
                    if response.status == 429 or (
                        response.status == 503 and worker_state == "draining"
                    ):
                        # Capacity rejected: don't count as circuit failure,
                        # but don't fully reset either (unlike original code)
                        last_error = WorkerUnavailable(
                            f"worker at capacity HTTP {response.status}: {detail}"
                        )
                        logger.info(
                            "Worker at capacity task_id=%s attempt=%s/%s url=%s",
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

        raise WorkerUnavailable(f"all worker attempts failed for {task_id}") from last_error
