"""Shared worker registry using Redis for multi-dispatcher coordination."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import asdict, dataclass
from typing import Optional

import redis.asyncio as redis

logger = logging.getLogger(__name__)


@dataclass
class WorkerInfo:
    """Worker metadata stored in Redis."""

    worker_id: str
    addr: str
    in_flight: int = 0
    last_heartbeat: float = 0.0
    total_processed: int = 0
    total_errors: int = 0


class SharedRegistry:
    """
    Redis-backed worker registry shared across multiple Dispatcher instances.

    Design:
    - Worker list: Redis Set "workers:all"
    - Worker data: Redis Hash "worker:{worker_id}" with JSON
    - in_flight: Redis String "worker:{worker_id}:in_flight" (atomic INCR/DECR)
    - TTL: Each worker key expires after heartbeat_timeout
    """

    def __init__(
        self,
        redis_url: str = "redis://localhost:6379/0",
        heartbeat_timeout: int = 30,
    ):
        self.redis_url = redis_url
        self.heartbeat_timeout = heartbeat_timeout
        self._client: Optional[redis.Redis] = None
        self._health_check_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        """Connect to Redis."""
        self._client = await redis.from_url(
            self.redis_url, encoding="utf-8", decode_responses=True
        )
        logger.info("Connected to Redis registry redis_url=%s", self.redis_url)

    async def stop(self) -> None:
        """Disconnect from Redis."""
        if self._client:
            await self._client.close()
            self._client = None

    async def register(self, worker_id: str, addr: str) -> None:
        """Register worker (idempotent, resets in_flight)."""
        assert self._client is not None

        worker_key = f"worker:{worker_id}"
        in_flight_key = f"worker:{worker_id}:in_flight"

        # Get existing stats or create new
        existing = await self._client.hgetall(worker_key)
        worker = WorkerInfo(
            worker_id=worker_id,
            addr=addr,
            in_flight=0,
            last_heartbeat=time.time(),
            total_processed=int(existing.get("total_processed", 0)),
            total_errors=int(existing.get("total_errors", 0)),
        )

        # Atomic multi-operation
        pipe = self._client.pipeline()
        pipe.sadd("workers:all", worker_id)
        pipe.hset(worker_key, mapping=asdict(worker))
        pipe.set(in_flight_key, 0)
        pipe.expire(worker_key, self.heartbeat_timeout * 2)
        pipe.expire(in_flight_key, self.heartbeat_timeout * 2)
        await pipe.execute()

        logger.info("Worker registered worker_id=%s addr=%s", worker_id, addr)

    async def heartbeat(
        self, worker_id: str, stats: Optional[dict] = None
    ) -> bool:
        """Update heartbeat and stats. Returns False if worker not registered."""
        assert self._client is not None

        worker_key = f"worker:{worker_id}"
        in_flight_key = f"worker:{worker_id}:in_flight"

        # Check existence
        exists = await self._client.exists(worker_key)
        if not exists:
            logger.warning("Heartbeat from unregistered worker worker_id=%s", worker_id)
            return False

        # Update timestamp and stats
        updates = {"last_heartbeat": time.time()}
        if stats:
            if "processed" in stats:
                updates["total_processed"] = stats["processed"]
            if "errors" in stats:
                updates["total_errors"] = stats["errors"]

        pipe = self._client.pipeline()
        pipe.hset(worker_key, mapping=updates)
        pipe.expire(worker_key, self.heartbeat_timeout * 2)
        pipe.expire(in_flight_key, self.heartbeat_timeout * 2)
        await pipe.execute()

        return True

    async def deregister(self, worker_id: str) -> bool:
        """Remove worker explicitly."""
        assert self._client is not None

        worker_key = f"worker:{worker_id}"
        in_flight_key = f"worker:{worker_id}:in_flight"

        pipe = self._client.pipeline()
        pipe.srem("workers:all", worker_id)
        pipe.delete(worker_key)
        pipe.delete(in_flight_key)
        result = await pipe.execute()

        existed = result[0] > 0
        if existed:
            logger.info("Worker deregistered worker_id=%s", worker_id)
        return existed

    async def select_least_loaded(self) -> Optional[str]:
        """
        Select worker with minimum in_flight (globally across all Dispatchers).
        Also filters out workers with stale heartbeat.
        """
        assert self._client is not None

        worker_ids = await self._client.smembers("workers:all")
        if not worker_ids:
            return None

        # Batch fetch in_flight and metadata
        pipe = self._client.pipeline()
        for wid in worker_ids:
            pipe.get(f"worker:{wid}:in_flight")
            pipe.hgetall(f"worker:{wid}")
        results = await pipe.execute()

        candidates = []
        now = time.time()

        for i, wid in enumerate(sorted(worker_ids)):  # sorted for determinism
            in_flight_raw = results[i * 2]
            metadata = results[i * 2 + 1]

            if not metadata:
                continue  # Worker expired

            last_heartbeat = float(metadata.get("last_heartbeat", 0))
            if now - last_heartbeat > self.heartbeat_timeout:
                continue  # Stale heartbeat

            in_flight = int(in_flight_raw) if in_flight_raw else 0
            addr = metadata.get("addr")
            if addr:
                candidates.append((in_flight, addr))

        if not candidates:
            return None

        # Select minimum in_flight
        candidates.sort()
        return candidates[0][1]

    async def increment_in_flight(self, addr: str) -> None:
        """Atomically increment in_flight counter."""
        assert self._client is not None

        # Reverse lookup: addr -> worker_id
        worker_ids = await self._client.smembers("workers:all")
        for wid in worker_ids:
            worker_addr = await self._client.hget(f"worker:{wid}", "addr")
            if worker_addr == addr:
                await self._client.incr(f"worker:{wid}:in_flight")
                return

    async def decrement_in_flight(self, addr: str) -> None:
        """Atomically decrement in_flight counter."""
        assert self._client is not None

        worker_ids = await self._client.smembers("workers:all")
        for wid in worker_ids:
            worker_addr = await self._client.hget(f"worker:{wid}", "addr")
            if worker_addr == addr:
                await self._client.decr(f"worker:{wid}:in_flight")
                return

    async def record_success(self, addr: str) -> None:
        """Record successful task."""
        assert self._client is not None

        worker_ids = await self._client.smembers("workers:all")
        for wid in worker_ids:
            worker_addr = await self._client.hget(f"worker:{wid}", "addr")
            if worker_addr == addr:
                await self._client.hincrby(f"worker:{wid}", "total_processed", 1)
                return

    async def record_error(self, addr: str) -> None:
        """Record task error."""
        assert self._client is not None

        worker_ids = await self._client.smembers("workers:all")
        for wid in worker_ids:
            worker_addr = await self._client.hget(f"worker:{wid}", "addr")
            if worker_addr == addr:
                await self._client.hincrby(f"worker:{wid}", "total_errors", 1)
                return

    async def get_stats(self) -> dict:
        """Get all workers stats."""
        assert self._client is not None

        worker_ids = await self._client.smembers("workers:all")
        workers = []

        for wid in sorted(worker_ids):
            metadata = await self._client.hgetall(f"worker:{wid}")
            if not metadata:
                continue

            in_flight = int(
                await self._client.get(f"worker:{wid}:in_flight") or 0
            )

            workers.append({
                "worker_id": wid,
                "addr": metadata.get("addr"),
                "in_flight": in_flight,
                "processed": int(metadata.get("total_processed", 0)),
                "errors": int(metadata.get("total_errors", 0)),
                "last_heartbeat_age": time.time() - float(metadata.get("last_heartbeat", 0)),
            })

        return {"total_workers": len(workers), "workers": workers}
