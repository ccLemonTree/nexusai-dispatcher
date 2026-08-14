"""Test worker registry functionality."""
import asyncio
import time

import pytest

from dispatcher.registry import WorkerRegistry


@pytest.mark.asyncio
async def test_register_worker():
    """Test basic worker registration."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    assert len(registry.workers) == 1
    assert registry.workers["worker-1"].addr == "http://worker-1:8080"
    assert registry.workers["worker-1"].in_flight == 0

    await registry.stop()


@pytest.mark.asyncio
async def test_heartbeat():
    """Test heartbeat updates timestamp."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    initial_heartbeat = registry.workers["worker-1"].last_heartbeat

    await asyncio.sleep(0.1)
    success = await registry.heartbeat("worker-1")
    assert success
    assert registry.workers["worker-1"].last_heartbeat > initial_heartbeat

    await registry.stop()


@pytest.mark.asyncio
async def test_heartbeat_unregistered_worker():
    """Test heartbeat from unregistered worker returns False."""
    registry = WorkerRegistry()
    await registry.start()

    success = await registry.heartbeat("unknown-worker")
    assert not success

    await registry.stop()


@pytest.mark.asyncio
async def test_deregister():
    """Test explicit deregistration."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    assert len(registry.workers) == 1

    existed = await registry.deregister("worker-1")
    assert existed
    assert len(registry.workers) == 0

    existed = await registry.deregister("worker-1")
    assert not existed

    await registry.stop()


@pytest.mark.asyncio
async def test_select_least_loaded():
    """Test least-connections selection."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    await registry.register("worker-2", "http://worker-2:8080")
    await registry.register("worker-3", "http://worker-3:8080")

    # All have in_flight=0, should return one of them
    selected = registry.select_least_loaded()
    assert selected in [
        "http://worker-1:8080",
        "http://worker-2:8080",
        "http://worker-3:8080",
    ]

    # Set different in_flight counts
    registry.workers["worker-1"].in_flight = 5
    registry.workers["worker-2"].in_flight = 2
    registry.workers["worker-3"].in_flight = 8

    # Should select worker-2 (lowest in_flight)
    selected = registry.select_least_loaded()
    assert selected == "http://worker-2:8080"

    await registry.stop()


@pytest.mark.asyncio
async def test_select_when_empty():
    """Test selection when no workers registered."""
    registry = WorkerRegistry()
    await registry.start()

    selected = registry.select_least_loaded()
    assert selected is None

    await registry.stop()


@pytest.mark.asyncio
async def test_increment_decrement_in_flight():
    """Test in_flight counter management."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    assert registry.workers["worker-1"].in_flight == 0

    registry.increment_in_flight("http://worker-1:8080")
    assert registry.workers["worker-1"].in_flight == 1

    registry.increment_in_flight("http://worker-1:8080")
    assert registry.workers["worker-1"].in_flight == 2

    registry.decrement_in_flight("http://worker-1:8080")
    assert registry.workers["worker-1"].in_flight == 1

    registry.decrement_in_flight("http://worker-1:8080")
    assert registry.workers["worker-1"].in_flight == 0

    # Should not go negative
    registry.decrement_in_flight("http://worker-1:8080")
    assert registry.workers["worker-1"].in_flight == 0

    await registry.stop()


@pytest.mark.asyncio
async def test_health_check_removes_stale_workers():
    """Test health check removes workers with no heartbeat."""
    registry = WorkerRegistry()
    registry.heartbeat_timeout = 0.2  # 200ms timeout for test
    registry.health_check_interval = 0.1  # Check every 100ms
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    await registry.register("worker-2", "http://worker-2:8080")
    assert len(registry.workers) == 2

    # Keep worker-1 alive with heartbeats
    async def keep_alive():
        for _ in range(5):
            await asyncio.sleep(0.1)
            await registry.heartbeat("worker-1")

    heartbeat_task = asyncio.create_task(keep_alive())

    # Wait for health check to run
    await asyncio.sleep(0.5)

    # worker-2 should be removed (no heartbeat)
    # worker-1 should still be present (active heartbeats)
    assert "worker-1" in registry.workers
    assert "worker-2" not in registry.workers

    await heartbeat_task
    await registry.stop()


@pytest.mark.asyncio
async def test_record_stats():
    """Test recording success/error stats."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    assert registry.workers["worker-1"].total_processed == 0
    assert registry.workers["worker-1"].total_errors == 0

    registry.record_success("http://worker-1:8080")
    assert registry.workers["worker-1"].total_processed == 1

    registry.record_error("http://worker-1:8080")
    assert registry.workers["worker-1"].total_errors == 1

    await registry.stop()


@pytest.mark.asyncio
async def test_get_stats():
    """Test stats API."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    await registry.register("worker-2", "http://worker-2:8080")

    registry.workers["worker-1"].in_flight = 3
    registry.workers["worker-1"].total_processed = 100
    registry.workers["worker-2"].in_flight = 1

    stats = await registry.get_stats()
    assert stats["total_workers"] == 2
    assert len(stats["workers"]) == 2

    worker1_stats = next(w for w in stats["workers"] if w["worker_id"] == "worker-1")
    assert worker1_stats["in_flight"] == 3
    assert worker1_stats["processed"] == 100
    assert worker1_stats["addr"] == "http://worker-1:8080"

    await registry.stop()


@pytest.mark.asyncio
async def test_re_registration_resets_in_flight():
    """Test that re-registering a worker resets in_flight counter."""
    registry = WorkerRegistry()
    await registry.start()

    await registry.register("worker-1", "http://worker-1:8080")
    registry.workers["worker-1"].in_flight = 5
    registry.workers["worker-1"].total_processed = 100

    # Re-register (e.g., worker restarted)
    await registry.register("worker-1", "http://worker-1:8080")

    # in_flight should be reset, but stats preserved
    assert registry.workers["worker-1"].in_flight == 0
    assert registry.workers["worker-1"].total_processed == 100

    await registry.stop()
