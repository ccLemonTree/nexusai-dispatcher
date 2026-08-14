"""Worker registration and health management."""
from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Dict, Optional

logger = logging.getLogger(__name__)


@dataclass
class WorkerInfo:
    """Worker registration metadata."""
    worker_id: str
    addr: str
    in_flight: int = 0
    last_heartbeat: float = field(default_factory=time.monotonic)
    registered_at: float = field(default_factory=time.monotonic)
    total_processed: int = 0
    total_errors: int = 0


class WorkerRegistry:
    """
    Manages dynamic worker registration, heartbeats, and load-based routing.
    Thread-safe for concurrent registration/heartbeat/selection operations.
    """

    def __init__(self) -> None:
        self.workers: Dict[str, WorkerInfo] = {}
        self._lock = asyncio.Lock()
        self.heartbeat_timeout = float(os.getenv("DISPATCHER_HEARTBEAT_TIMEOUT", "30"))
        self.health_check_interval = float(
            os.getenv("DISPATCHER_HEALTH_CHECK_INTERVAL", "10")
        )
        self._health_check_task: Optional[asyncio.Task] = None
        self._shutdown = asyncio.Event()

    async def register(self, worker_id: str, addr: str) -> None:
        """
        Register a new worker or update existing registration.
        Called when worker starts or re-registers after crash.
        """
        async with self._lock:
            if worker_id in self.workers:
                existing = self.workers[worker_id]
                logger.info(
                    "Worker re-registered worker_id=%s addr=%s "
                    "previous_in_flight=%s processed=%s",
                    worker_id,
                    addr,
                    existing.in_flight,
                    existing.total_processed,
                )
                # Reset in_flight on re-registration (worker restarted)
                existing.addr = addr
                existing.in_flight = 0
                existing.last_heartbeat = time.monotonic()
            else:
                self.workers[worker_id] = WorkerInfo(worker_id=worker_id, addr=addr)
                logger.info(
                    "Worker registered worker_id=%s addr=%s total_workers=%s",
                    worker_id,
                    addr,
                    len(self.workers),
                )

    async def heartbeat(
        self, worker_id: str, stats: Optional[dict] = None
    ) -> bool:
        """
        Update worker's last heartbeat timestamp and optional stats.
        Returns True if worker exists, False if not registered.
        """
        async with self._lock:
            if worker_id not in self.workers:
                logger.warning(
                    "Heartbeat from unregistered worker worker_id=%s", worker_id
                )
                return False
            worker = self.workers[worker_id]
            worker.last_heartbeat = time.monotonic()
            if stats:
                worker.total_processed = stats.get("processed", worker.total_processed)
                worker.total_errors = stats.get("errors", worker.total_errors)
            return True

    async def deregister(self, worker_id: str) -> bool:
        """
        Explicitly remove a worker (called on graceful shutdown).
        Returns True if worker existed.
        """
        async with self._lock:
            if worker_id in self.workers:
                worker = self.workers.pop(worker_id)
                logger.info(
                    "Worker deregistered worker_id=%s processed=%s errors=%s",
                    worker_id,
                    worker.total_processed,
                    worker.total_errors,
                )
                return True
            return False

    def select_least_loaded(self) -> Optional[str]:
        """
        Select worker with minimum in_flight tasks (least-connections).
        No lock needed - read-only and monotonic() is thread-safe.
        Returns worker address or None if no workers available.
        """
        if not self.workers:
            return None
        worker = min(self.workers.values(), key=lambda w: w.in_flight)
        return worker.addr

    def increment_in_flight(self, addr: str) -> None:
        """Increment in_flight counter for a worker by address."""
        for worker in self.workers.values():
            if worker.addr == addr:
                worker.in_flight += 1
                return

    def decrement_in_flight(self, addr: str) -> None:
        """Decrement in_flight counter for a worker by address."""
        for worker in self.workers.values():
            if worker.addr == addr:
                worker.in_flight = max(0, worker.in_flight - 1)
                return

    def record_success(self, addr: str) -> None:
        """Record successful task completion."""
        for worker in self.workers.values():
            if worker.addr == addr:
                worker.total_processed += 1
                return

    def record_error(self, addr: str) -> None:
        """Record task error."""
        for worker in self.workers.values():
            if worker.addr == addr:
                worker.total_errors += 1
                return

    async def get_stats(self) -> dict:
        """Return current registry statistics."""
        async with self._lock:
            return {
                "total_workers": len(self.workers),
                "workers": [
                    {
                        "worker_id": w.worker_id,
                        "addr": w.addr,
                        "in_flight": w.in_flight,
                        "uptime_seconds": int(time.monotonic() - w.registered_at),
                        "processed": w.total_processed,
                        "errors": w.total_errors,
                        "last_heartbeat_age": int(
                            time.monotonic() - w.last_heartbeat
                        ),
                    }
                    for w in self.workers.values()
                ],
            }

    async def _health_check_loop(self) -> None:
        """
        Background task to remove stale workers (no heartbeat for >timeout).
        Runs every health_check_interval seconds.
        """
        logger.info(
            "Worker health check started interval=%ss timeout=%ss",
            self.health_check_interval,
            self.heartbeat_timeout,
        )
        while not self._shutdown.is_set():
            try:
                await asyncio.sleep(self.health_check_interval)
                now = time.monotonic()
                async with self._lock:
                    stale = [
                        (wid, w)
                        for wid, w in self.workers.items()
                        if now - w.last_heartbeat > self.heartbeat_timeout
                    ]
                    for worker_id, worker in stale:
                        self.workers.pop(worker_id)
                        logger.warning(
                            "Worker removed due to heartbeat timeout worker_id=%s "
                            "addr=%s in_flight=%s last_heartbeat_age=%ss",
                            worker_id,
                            worker.addr,
                            worker.in_flight,
                            int(now - worker.last_heartbeat),
                        )
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Health check loop error")

    async def start(self) -> None:
        """Start background health check task."""
        if self._health_check_task is None:
            self._health_check_task = asyncio.create_task(self._health_check_loop())

    async def stop(self) -> None:
        """Stop health check and cleanup."""
        self._shutdown.set()
        if self._health_check_task is not None:
            self._health_check_task.cancel()
            try:
                await self._health_check_task
            except asyncio.CancelledError:
                pass
            self._health_check_task = None
        async with self._lock:
            logger.info(
                "Worker registry stopped total_workers=%s", len(self.workers)
            )
            self.workers.clear()
