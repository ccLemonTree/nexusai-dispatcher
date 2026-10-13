from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
from collections import deque
from collections.abc import Callable

from aiokafka import AIOKafkaConsumer
from aiokafka.abc import ConsumerRebalanceListener
from aiokafka.errors import (
    CommitFailedError,
    IllegalGenerationError,
    IllegalStateError,
    UnknownMemberIdError,
)
from aiokafka.structs import TopicPartition

from dispatcher.producer import send_result, stop_producer
from dispatcher.worker_http import WorkerClient, WorkerRejected
from dispatcher.worker_pool import WorkerPool

logger = logging.getLogger(__name__)

MAX_CONCURRENT = max(
    1, int(os.getenv("DISPATCHER_MAX_IN_FLIGHT", "448"))
)
LOW_WATERMARK = min(
    MAX_CONCURRENT - 1,
    max(0, int(os.getenv("DISPATCHER_LOW_WATERMARK", "360"))),
)
RETRY_BACKOFF = float(os.getenv("DISPATCHER_RETRY_BACKOFF", "2"))
SHUTDOWN_TIMEOUT = float(os.getenv("KAFKA_SHUTDOWN_DRAIN_TIMEOUT", "90"))

_shutdown = asyncio.Event()


def _next_pause_state(in_flight: int, paused: bool) -> bool:
    if paused:
        return in_flight > LOW_WATERMARK
    return in_flight >= MAX_CONCURRENT


class RebalanceEpoch:
    def __init__(self) -> None:
        self.epoch = 0
        self.rebalancing = True

    def begin(self) -> int:
        self.epoch += 1
        self.rebalancing = True
        return self.epoch

    def finish(self) -> None:
        self.rebalancing = False

    def valid(self, epoch: int) -> bool:
        return not self.rebalancing and epoch == self.epoch


class PartitionTracker:
    """Commit only the longest completed prefix in Kafka fetch order."""

    def __init__(self) -> None:
        self.offsets: deque[int] = deque()
        self.done: set[int] = set()
        self.lock = asyncio.Lock()

    def add(self, offset: int) -> None:
        self.offsets.append(offset)

    async def mark_done(self, offset: int, commit) -> bool:
        async with self.lock:
            self.done.add(offset)
            frontier = None
            for fetched_offset in self.offsets:
                if fetched_offset not in self.done:
                    break
                frontier = fetched_offset
            if frontier is None or not await commit(frontier + 1):
                return False
            while self.offsets:
                completed = self.offsets.popleft()
                self.done.discard(completed)
                if completed == frontier:
                    break
            return True


def _sasl_kwargs() -> dict:
    username = os.getenv("KAFKA_USERNAME", "")
    if not username:
        return {}
    return {
        "security_protocol": "SASL_PLAINTEXT",
        "sasl_mechanism": os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256"),
        "sasl_plain_username": username,
        "sasl_plain_password": os.getenv("KAFKA_PASSWORD", ""),
    }


def _register_signals() -> None:
    try:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, _shutdown.set)
    except NotImplementedError:
        signal.signal(signal.SIGINT, lambda _sig, _frame: _shutdown.set())


async def _commit(
    consumer: AIOKafkaConsumer,
    partition: TopicPartition,
    offset: int,
    epoch: int,
    state: RebalanceEpoch,
) -> bool:
    if not state.valid(epoch) or partition not in consumer.assignment():
        return False
    try:
        await consumer.commit({partition: offset})
        return True
    except (
        CommitFailedError,
        IllegalStateError,
        IllegalGenerationError,
        UnknownMemberIdError,
    ) as error:
        logger.warning(
            "Commit interrupted by rebalance partition=%s offset=%s error=%s",
            partition.partition,
            offset,
            type(error).__name__,
        )
        return False


async def _process_message(
    message,
    partition: TopicPartition,
    consumer: AIOKafkaConsumer,
    workers: WorkerClient,
    tracker: PartitionTracker,
    epoch: int,
    state: RebalanceEpoch,
) -> None:
    task_id = f"{message.topic}:{message.partition}:{message.offset}"
    logger.info(
        "Task dispatched task_id=%s topic=%s partition=%s offset=%s",
        task_id,
        message.topic,
        message.partition,
        message.offset,
    )

    while not _shutdown.is_set() and state.valid(epoch):
        try:
            result = await workers.process(message.value, task_id)
            break
        except WorkerRejected as error:
            try:
                message_id = json.loads(message.value.decode("utf-8")).get("id", 0)
            except (AttributeError, UnicodeDecodeError, json.JSONDecodeError):
                message_id = 0
            result = {
                "id": message_id,
                "error": (
                    f"inference request rejected: HTTP {error.status} "
                    f"{error.detail}"
                ),
            }
            break
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Inference dispatch failed task_id=%s", task_id)
            try:
                await asyncio.wait_for(_shutdown.wait(), timeout=RETRY_BACKOFF)
            except asyncio.TimeoutError:
                pass
    else:
        return

    result["taskId"] = task_id
    while not _shutdown.is_set() and state.valid(epoch):
        try:
            await send_result(result)
            break
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Result publish failed task_id=%s", task_id)
            try:
                await asyncio.wait_for(_shutdown.wait(), timeout=RETRY_BACKOFF)
            except asyncio.TimeoutError:
                pass
    else:
        return

    async def commit(offset: int) -> bool:
        return await _commit(consumer, partition, offset, epoch, state)

    committed = await tracker.mark_done(message.offset, commit)
    logger.info(
        "Task completed task_id=%s result_published=true commit_advanced=%s",
        task_id,
        str(committed).lower(),
    )


class DispatcherRebalanceListener(ConsumerRebalanceListener):
    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        state: RebalanceEpoch,
        active_tasks: Callable[[], set[asyncio.Task]],
        reset_trackers: Callable[[], None] = lambda: None,
    ) -> None:
        self.consumer = consumer
        self.state = state
        self.active_tasks = active_tasks
        self.reset_trackers = reset_trackers

    async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        epoch = self.state.begin()
        tasks = self.active_tasks()
        logger.info(
            "Partitions revoked epoch=%s partitions=%s in_flight=%s",
            epoch,
            sorted(partition.partition for partition in revoked),
            len(tasks),
        )
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.reset_trackers()

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        if assigned:
            self.consumer.resume(*assigned)
        self.state.finish()
        logger.info(
            "Partitions assigned partitions=%s",
            sorted(partition.partition for partition in assigned),
        )


async def run_dispatcher() -> None:
    _register_signals()
    state = RebalanceEpoch()
    worker_pool = WorkerPool()
    workers = WorkerClient(worker_pool)
    pending: set[asyncio.Task] = set()
    trackers: dict[TopicPartition, PartitionTracker] = {}

    consumer = AIOKafkaConsumer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        group_id=os.getenv("KAFKA_CONSUMER_GROUP", "nexusai-dispatcher"),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=MAX_CONCURRENT,
        session_timeout_ms=int(os.getenv("KAFKA_SESSION_TIMEOUT_MS", "60000")),
        heartbeat_interval_ms=int(os.getenv("KAFKA_HEARTBEAT_INTERVAL_MS", "20000")),
        max_poll_interval_ms=int(os.getenv("KAFKA_MAX_POLL_INTERVAL_MS", "1800000")),
        request_timeout_ms=int(os.getenv("KAFKA_REQUEST_TIMEOUT_MS", "120000")),
        **_sasl_kwargs(),
    )

    listener = DispatcherRebalanceListener(
        consumer,
        state,
        lambda: {task for task in pending if not task.done()},
        trackers.clear,
    )
    consumer.subscribe(
        [os.getenv("KAFKA_INPUT_TOPIC", "model_analyse")], listener=listener
    )

    started = False
    await worker_pool.start()
    await workers.start()
    try:
        await asyncio.wait_for(
            consumer.start(),
            timeout=float(os.getenv("KAFKA_STARTUP_TIMEOUT", "180")),
        )
        started = True
        logger.info(
            "NexusAi Dispatcher started high_watermark=%s low_watermark=%s",
            MAX_CONCURRENT,
            LOW_WATERMARK,
        )

        paused = False
        partitions: deque[TopicPartition] = deque()
        empty_polls = 0
        while not _shutdown.is_set():
            if state.rebalancing:
                await asyncio.sleep(0.1)
                continue
            should_pause = _next_pause_state(len(pending), paused)
            if should_pause != paused:
                assigned = consumer.assignment()
                if assigned:
                    if should_pause:
                        consumer.pause(*assigned)
                    else:
                        consumer.resume(*assigned)
                paused = should_pause

            if paused:
                await asyncio.wait(
                    pending, timeout=1, return_when=asyncio.FIRST_COMPLETED
                )
                continue

            assigned = consumer.assignment()
            if set(partitions) != assigned:
                partitions = deque(sorted(assigned))
                empty_polls = 0
            if not partitions:
                await asyncio.sleep(0.1)
                continue

            # Bound each partition's turn instead of draining Kafka buffers in order.
            partition = partitions[0]
            partitions.rotate(-1)
            batches = await consumer.getmany(
                partition,
                timeout_ms=0,
                max_records=min(
                    MAX_CONCURRENT - len(pending),
                    max(1, MAX_CONCURRENT // len(partitions)),
                ),
            )
            if not batches:
                empty_polls += 1
                if empty_polls >= len(partitions):
                    await asyncio.sleep(0.1)
                    empty_polls = 0
                continue
            empty_polls = 0
            for partition, messages in batches.items():
                tracker = trackers.setdefault(partition, PartitionTracker())
                for message in messages:
                    tracker.add(message.offset)
                    task = asyncio.create_task(
                        _process_message(
                            message,
                            partition,
                            consumer,
                            workers,
                            tracker,
                            state.epoch,
                            state,
                        ),
                        name=f"partition-{partition.partition}-{message.offset}",
                    )
                    pending.add(task)
                    task.add_done_callback(pending.discard)
    finally:
        if pending:
            _, unfinished = await asyncio.wait(pending, timeout=SHUTDOWN_TIMEOUT)
            for task in unfinished:
                task.cancel()
            if unfinished:
                await asyncio.gather(*unfinished, return_exceptions=True)
        if started:
            await consumer.stop()
        await workers.close()
        await worker_pool.stop()
        await stop_producer()
        logger.info("NexusAi Dispatcher stopped")
