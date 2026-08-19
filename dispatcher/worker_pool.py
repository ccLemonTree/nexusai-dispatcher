from __future__ import annotations

import asyncio
import logging
import os
import socket
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)


@dataclass
class WorkerEndpoint:
    in_flight: int = 0
    retiring: bool = False


Resolver = Callable[[str, int], Awaitable[set[str]]]


class WorkerPool:
    """Discover worker endpoints and reserve the least-loaded endpoint."""

    def __init__(self, resolver: Resolver | None = None) -> None:
        self.host = os.getenv(
            "WORKER_SERVICE_HOST",
            "nexusai-worker.default.svc.cluster.local",
        )
        self.port = int(os.getenv("WORKER_SERVICE_PORT", "8080"))
        self.static_endpoints = self._parse_endpoints(
            os.getenv("WORKER_ENDPOINTS", "")
        )
        self.refresh_interval = max(
            0.1, float(os.getenv("WORKER_DISCOVERY_INTERVAL", "3"))
        )
        self._resolver = resolver or self._resolve_dns
        self._workers: dict[str, WorkerEndpoint] = {}
        self._lock = asyncio.Lock()
        self._refresh_task: asyncio.Task | None = None
        self._tie_cursor = 0

    @staticmethod
    def _parse_endpoints(value: str) -> set[str]:
        endpoints = set()
        for item in value.split(","):
            endpoint = item.strip().rstrip("/")
            if not endpoint:
                continue
            if "://" not in endpoint:
                endpoint = f"http://{endpoint}"
            parsed = urlsplit(endpoint)
            if (
                parsed.scheme not in {"http", "https"}
                or not parsed.hostname
                or parsed.username
                or parsed.password
            ):
                raise ValueError(f"invalid WORKER_ENDPOINTS entry: {item!r}")
            try:
                port = parsed.port
            except ValueError as error:
                raise ValueError(
                    f"invalid WORKER_ENDPOINTS entry: {item!r}"
                ) from error
            if (
                port is None
                or parsed.path not in {"", "/"}
                or parsed.query
                or parsed.fragment
            ):
                raise ValueError(
                    f"invalid WORKER_ENDPOINTS entry: {item!r}; "
                    "use a worker base URL with an explicit port"
                )
            endpoints.add(endpoint)
        return endpoints

    async def _resolve_dns(self, host: str, port: int) -> set[str]:
        loop = asyncio.get_running_loop()
        records = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        urls = set()
        for _family, _type, _proto, _canonname, sockaddr in records:
            address = sockaddr[0]
            if ":" in address:
                address = f"[{address}]"
            urls.add(f"http://{address}:{port}")
        return urls

    async def refresh_once(self) -> None:
        if self.static_endpoints:
            discovered = self.static_endpoints
        else:
            try:
                discovered = await self._resolver(self.host, self.port)
            except (OSError, asyncio.TimeoutError) as error:
                logger.warning(
                    "Worker DNS discovery failed host=%s: %s", self.host, error
                )
                return

        async with self._lock:
            for url in discovered:
                endpoint = self._workers.setdefault(url, WorkerEndpoint())
                endpoint.retiring = False
            for url in set(self._workers) - discovered:
                endpoint = self._workers[url]
                endpoint.retiring = True
                if endpoint.in_flight == 0:
                    self._workers.pop(url)

    async def reserve(self, exclude: set[str] | None = None) -> str | None:
        excluded = exclude or set()
        async with self._lock:
            candidates = [
                (endpoint.in_flight, url)
                for url, endpoint in self._workers.items()
                if not endpoint.retiring and url not in excluded
            ]
            if not candidates:
                return None
            lowest = min(in_flight for in_flight, _url in candidates)
            tied = [url for in_flight, url in candidates if in_flight == lowest]
            selected = tied[self._tie_cursor % len(tied)]
            self._tie_cursor += 1
            self._workers[selected].in_flight += 1
            return selected

    async def release(self, url: str | None) -> None:
        if url is None:
            return
        async with self._lock:
            endpoint = self._workers.get(url)
            if endpoint is None:
                return
            endpoint.in_flight = max(0, endpoint.in_flight - 1)
            if endpoint.retiring and endpoint.in_flight == 0:
                self._workers.pop(url)

    async def snapshot(self) -> dict[str, dict[str, int | bool]]:
        async with self._lock:
            return {
                url: {
                    "in_flight": endpoint.in_flight,
                    "retiring": endpoint.retiring,
                }
                for url, endpoint in self._workers.items()
            }

    async def _refresh_loop(self) -> None:
        while True:
            await asyncio.sleep(self.refresh_interval)
            await self.refresh_once()

    async def start(self) -> None:
        await self.refresh_once()
        if self._refresh_task is None:
            self._refresh_task = asyncio.create_task(self._refresh_loop())

    async def stop(self) -> None:
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass
            self._refresh_task = None
