from __future__ import annotations

import asyncio
import logging
import os
import time

import aiohttp

from dispatcher.worker_metrics import WorkerCallMetrics
from dispatcher.worker_pool import WorkerPool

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
        self.succeeded()

    def failed(self, now: float | None = None) -> None:
        now = time.monotonic() if now is None else now
        self.probe_in_flight = False
        self.failures += 1
        if self.failures >= self.failure_threshold:
            self.open_until = now + self.cooldown


class WorkerClient:
    def __init__(self, pool: WorkerPool) -> None:
        self.pool = pool
        self.retries = max(1, int(os.getenv("DISPATCHER_WORKER_RETRIES", "5")))
        self.timeout = float(os.getenv("DISPATCHER_WORKER_TIMEOUT", "120"))
        self.retry_backoff = max(
            0.0, float(os.getenv("DISPATCHER_WORKER_RETRY_BACKOFF", "0.2"))
        )
        self._failure_threshold = max(
            1, int(os.getenv("DISPATCHER_CIRCUIT_FAILURES", "3"))
        )
        self._cooldown = max(
            0.0, float(os.getenv("DISPATCHER_CIRCUIT_COOLDOWN", "30"))
        )
        self.token = os.environ["WORKER_AUTH_TOKEN"]
        if not self.token:
            raise ValueError("WORKER_AUTH_TOKEN must not be empty")
        self.metrics_enabled = os.getenv(
            "WORKER_METRICS_ENABLED", "true"
        ).lower() not in {"0", "false", "no", "off"}
        self._circuits: dict[str, CircuitBreaker] = {}
        self._session: aiohttp.ClientSession | None = None
        self.metrics = WorkerCallMetrics()
        self._metrics_task: asyncio.Task | None = None

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.timeout)
            )
        if self.metrics_enabled and self._metrics_task is None:
            self._metrics_task = asyncio.create_task(self._flush_metrics_loop())

    async def close(self) -> None:
        if self._metrics_task is not None:
            self._metrics_task.cancel()
            try:
                await self._metrics_task
            except asyncio.CancelledError:
                pass
            self._metrics_task = None
        if self.metrics_enabled:
            try:
                await self.metrics.flush()
            except OSError:
                logger.exception("Worker call metrics flush failed")
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _flush_metrics_loop(self) -> None:
        while True:
            await asyncio.sleep(60 - time.time() % 60)
            try:
                await self.metrics.flush()
            except OSError:
                logger.exception("Worker call metrics flush failed")

    def _circuit(self, url: str) -> CircuitBreaker:
        return self._circuits.setdefault(
            url, CircuitBreaker(self._failure_threshold, self._cooldown)
        )

    async def process(self, raw: bytes, task_id: str) -> dict:
        await self.start()
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
            "X-Task-ID": task_id,
        }
        tried: set[str] = set()
        last_error: Exception | None = None
        attempts = 0

        while attempts < self.retries:
            url = await self.pool.reserve(exclude=tried)
            if url is None:
                break
            circuit = self._circuit(url)
            if not circuit.allow():
                tried.add(url)
                await self.pool.release(url)
                continue

            tried.add(url)
            attempts += 1
            try:
                assert self._session is not None
                async with self._session.post(
                    f"{url}/process", data=raw, headers=headers
                ) as response:
                    await self.pool.update_capacity(
                        url,
                        response.headers.get("X-Worker-Weight"),
                        response.headers.get("X-Worker-Max-Concurrent"),
                    )
                    if response.status == 200:
                        worker_id = (
                            response.headers.get("X-Worker-ID", "").strip() or url
                        )
                        if self.metrics_enabled:
                            self.metrics.record(worker_id, url)
                        result = await response.json(content_type=None)
                        if not isinstance(result, dict):
                            raise WorkerUnavailable(
                                "worker returned a non-object result"
                            )
                        circuit.succeeded()
                        return result

                    detail = (await response.text())[:200]
                    connection = response.connection
                    if connection is not None:
                        connection.close()
                    worker_state = response.headers.get("X-Worker-State", "")
                    if response.status == 429 or (
                        response.status == 503 and worker_state == "draining"
                    ):
                        circuit.capacity_rejected()
                        last_error = WorkerUnavailable(
                            f"worker at capacity HTTP {response.status}: {detail}"
                        )
                        continue
                    if response.status in {400, 413, 415, 422}:
                        circuit.succeeded()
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
                logger.warning(
                    "Worker request failed task_id=%s attempt=%s/%s url=%s: %s",
                    task_id,
                    attempts,
                    self.retries,
                    url,
                    error,
                )
                if attempts < self.retries:
                    await asyncio.sleep(
                        min(self.retry_backoff * (2 ** (attempts - 1)), 1.0)
                    )
            finally:
                await self.pool.release(url)

        raise WorkerUnavailable(
            f"no healthy workers available for {task_id}"
        ) from last_error
