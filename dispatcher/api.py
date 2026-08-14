"""HTTP API for worker registration and management."""
from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from aiohttp import web

if TYPE_CHECKING:
    from dispatcher.registry import WorkerRegistry

logger = logging.getLogger(__name__)


def create_management_app(registry: WorkerRegistry) -> web.Application:
    """
    Create aiohttp app for worker registration/heartbeat endpoints.
    Runs on a separate port from the main service (default 8080).
    """

    async def register(request: web.Request) -> web.Response:
        """
        POST /register
        Body: {"worker_id": "worker-1", "addr": "http://worker-1:8080"}
        """
        try:
            data = await request.json()
        except Exception as e:
            logger.warning("Invalid register request: %s", e)
            raise web.HTTPBadRequest(text=f"invalid JSON: {e}")

        worker_id = data.get("worker_id", "").strip()
        addr = data.get("addr", "").strip()

        if not worker_id or not addr:
            raise web.HTTPBadRequest(
                text="worker_id and addr are required"
            )

        if not addr.startswith(("http://", "https://")):
            raise web.HTTPBadRequest(
                text="addr must start with http:// or https://"
            )

        await registry.register(worker_id, addr)
        return web.json_response(
            {"status": "registered", "worker_id": worker_id}
        )

    async def heartbeat(request: web.Request) -> web.Response:
        """
        POST /heartbeat
        Body: {
            "worker_id": "worker-1",
            "stats": {"processed": 1234, "errors": 5}  # optional
        }
        """
        try:
            data = await request.json()
        except Exception as e:
            logger.warning("Invalid heartbeat request: %s", e)
            raise web.HTTPBadRequest(text=f"invalid JSON: {e}")

        worker_id = data.get("worker_id", "").strip()
        if not worker_id:
            raise web.HTTPBadRequest(text="worker_id is required")

        stats = data.get("stats")
        success = await registry.heartbeat(worker_id, stats)

        if not success:
            # Worker not registered - instruct it to re-register
            raise web.HTTPNotFound(
                text="worker not registered, please call /register first"
            )

        return web.json_response({"status": "ok"})

    async def deregister(request: web.Request) -> web.Response:
        """
        POST /deregister
        Body: {"worker_id": "worker-1"}
        Called during worker graceful shutdown.
        """
        try:
            data = await request.json()
        except Exception as e:
            logger.warning("Invalid deregister request: %s", e)
            raise web.HTTPBadRequest(text=f"invalid JSON: {e}")

        worker_id = data.get("worker_id", "").strip()
        if not worker_id:
            raise web.HTTPBadRequest(text="worker_id is required")

        existed = await registry.deregister(worker_id)
        return web.json_response(
            {"status": "deregistered" if existed else "not_found"}
        )

    async def stats(request: web.Request) -> web.Response:
        """
        GET /stats
        Return current worker registry statistics.
        """
        data = await registry.get_stats()
        return web.json_response(data)

    async def health(request: web.Request) -> web.Response:
        """GET /health - always returns 200 for liveness probe."""
        return web.json_response({"status": "ok"})

    app = web.Application()
    app.router.add_post("/register", register)
    app.router.add_post("/heartbeat", heartbeat)
    app.router.add_post("/deregister", deregister)
    app.router.add_get("/stats", stats)
    app.router.add_get("/health", health)

    return app
