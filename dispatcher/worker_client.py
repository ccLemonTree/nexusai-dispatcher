from __future__ import annotations

import asyncio
import logging
import os
from itertools import cycle

import aiohttp

logger = logging.getLogger(__name__)


class WorkerUnavailable(RuntimeError):
    pass


class WorkerRejected(RuntimeError):
    def __init__(self, status: int, detail: str) -> None:
        self.status = status
        self.detail = detail
        super().__init__(f"worker returned HTTP {status}: {detail}")


class WorkerClient:
    def __init__(self) -> None:
        configured = os.getenv(
            "DISPATCHER_WORKER_URLS", "http://nexusai-worker:8080"
        )
        self.urls = tuple(
            url.strip().rstrip("/")
            for url in configured.split(",")
            if url.strip()
        )
        if not self.urls:
            raise ValueError("DISPATCHER_WORKER_URLS must contain at least one URL")

        self.retries = max(1, int(os.getenv("DISPATCHER_WORKER_RETRIES", "3")))
        self.timeout = float(os.getenv("DISPATCHER_WORKER_TIMEOUT", "60"))
        self.token = os.environ["WORKER_AUTH_TOKEN"]
        if not self.token:
            raise ValueError("WORKER_AUTH_TOKEN must not be empty")
        self._urls = cycle(self.urls)
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(force_close=True, ttl_dns_cache=0),
                timeout=aiohttp.ClientTimeout(total=self.timeout),
            )

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def process(self, raw: bytes, task_id: str) -> dict:
        await self.start()
        headers = {"Content-Type": "application/json", "X-Task-ID": task_id}
        headers["Authorization"] = f"Bearer {self.token}"

        last_error: Exception | None = None
        for attempt in range(1, self.retries + 1):
            url = next(self._urls)
            try:
                assert self._session is not None
                async with self._session.post(
                    f"{url}/process", data=raw, headers=headers
                ) as response:
                    if response.status == 200:
                        result = await response.json(content_type=None)
                        if not isinstance(result, dict):
                            raise WorkerUnavailable("worker returned a non-object result")
                        return result

                    detail = (await response.text())[:200]
                    if response.status in {400, 413, 415, 422}:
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
                logger.warning(
                    "Worker request failed task_id=%s attempt=%s/%s url=%s: %s",
                    task_id,
                    attempt,
                    self.retries,
                    url,
                    error,
                )
                if attempt < self.retries:
                    await asyncio.sleep(min(0.2 * (2 ** (attempt - 1)), 1.0))

        raise WorkerUnavailable(f"all worker attempts failed for {task_id}") from last_error
