"""HTTP API for worker registration and management."""
from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from aiohttp import web

if TYPE_CHECKING:
    from dispatcher.registry import WorkerRegistry

logger = logging.getLogger(__name__)


def verify_auth_token(request: web.Request) -> None:
    """Verify Authorization header matches expected token."""
    expected_token = request.app.get("worker_auth_token")
    if not expected_token:
        return  # No token configured, skip validation

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise web.HTTPUnauthorized(text="Missing or invalid Authorization header")

    token = auth_header[7:]  # Remove "Bearer " prefix
    if token != expected_token:
        raise web.HTTPUnauthorized(text="Invalid authentication token")


def validate_worker_address(addr: str) -> None:
    """
    Validate worker address to prevent SSRF attacks.

    Rules:
    - Must be http:// or https://
    - Must end with .svc.cluster.local (K8s internal DNS)
    - OR be a container name (for Docker Compose)
    - Block public IPs, localhost variations, metadata endpoints
    """
    if not addr:
        raise web.HTTPBadRequest(text="addr is required")

    if not (addr.startswith("http://") or addr.startswith("https://")):
        raise web.HTTPBadRequest(text="addr must start with http:// or https://")

    # Extract hostname
    from urllib.parse import urlparse
    parsed = urlparse(addr)
    hostname = parsed.hostname or ""

    # Allow K8s internal DNS
    if ".svc.cluster.local" in hostname:
        return

    # Allow single-word container names (Docker Compose)
    if "." not in hostname and hostname.replace("-", "").replace("_", "").isalnum():
        return

    # Block everything else (public IPs, localhost, metadata endpoints)
    blocked = [
        "localhost", "127.", "169.254.", "metadata", "link-local",
        "0.0.0.0", "[::", "::1"
    ]
    if any(pattern in hostname.lower() for pattern in blocked):
        raise web.HTTPBadRequest(text=f"addr hostname not allowed: {hostname}")

    # If hostname contains dots, it must end with .svc.cluster.local
    if "." in hostname:
        raise web.HTTPBadRequest(
            text="External addresses not allowed. Use K8s internal DNS (.svc.cluster.local)"
        )


def create_management_app(registry: WorkerRegistry, auth_token: str = "") -> web.Application:
    """
    Create aiohttp app for worker registration/heartbeat endpoints.
    Runs on a separate port from the main service (default 8080).
    """

    async def register(request: web.Request) -> web.Response:
        """
        POST /register
        Body: {"worker_id": "worker-1", "addr": "http://worker-1:8080"}
        """
        verify_auth_token(request)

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

        validate_worker_address(addr)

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
        verify_auth_token(request)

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
    app["registry"] = registry
    app["worker_auth_token"] = auth_token
    app.router.add_post("/register", register)
    app.router.add_post("/heartbeat", heartbeat)
    app.router.add_post("/deregister", deregister)
    app.router.add_get("/stats", stats)
    app.router.add_get("/health", health)

    return app
