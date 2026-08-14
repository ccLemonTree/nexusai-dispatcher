from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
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

from dispatcher.api import create_management_app
from dispatcher.producer import send_result, stop_producer
from dispatcher.registry import WorkerRegistry
from dispatcher.worker_client import WorkerClient, WorkerRejected

logger = logging.getLogger(__name__)

MAX_CONCURRENT = max(1, int(os.getenv("KAFKA_MAX_CONCURRENT", "16")))
RETRY_BACKOFF = float(os.getenv("DISPATCHER_RETRY_BACKOFF", "2"))
SHUTDOWN_TIMEOUT = float(os.getenv("KAFKA_SHUTDOWN_DRAIN_TIMEOUT", "90"))

_shutdown = asyncio.Event()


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


async def _process_partition(
    partition: TopicPartition,
    messages: list,
    consumer: AIOKafkaConsumer,
    workers: WorkerClient,
    epoch: int,
    state: RebalanceEpoch,
) -> None:
    current = None
    try:
        for current in messages:
            if _shutdown.is_set() or not state.valid(epoch):
                return

            task_id = f"{current.topic}:{current.partition}:{current.offset}"
            try:
                result = await workers.process(current.value, task_id)
            except WorkerRejected as error:
                try:
                    message_id = json.loads(current.value.decode("utf-8")).get("id", 0)
                except (AttributeError, UnicodeDecodeError, json.JSONDecodeError):
                    message_id = 0
                result = {
                    "id": message_id,
                    "error": f"inference request rejected: HTTP {error.status} {error.detail}",
                }
            result["taskId"] = task_id

            # Publish first. A crash before commit may duplicate taskId, but it
            # cannot silently lose an inference result.
            await send_result(result)
            if not await _commit(
                consumer, partition, current.offset + 1, epoch, state
            ):
                return

    except asyncio.CancelledError:
        raise
    except Exception:
        offset = current.offset if current is not None else "unknown"
        logger.exception(
            "Dispatch failed topic=%s partition=%s offset=%s",
            partition.topic,
            partition.partition,
            offset,
        )
        if (
            current is not None
            and state.valid(epoch)
            and partition in consumer.assignment()
        ):
            consumer.seek(partition, current.offset)
            try:
                await asyncio.wait_for(_shutdown.wait(), timeout=RETRY_BACKOFF)
            except asyncio.TimeoutError:
                pass
    finally:
        if (
            not _shutdown.is_set()
            and state.valid(epoch)
            and partition in consumer.assignment()
        ):
            consumer.resume(partition)


class DispatcherRebalanceListener(ConsumerRebalanceListener):
    def __init__(
        self,
        consumer: AIOKafkaConsumer,
        state: RebalanceEpoch,
        active_tasks: Callable[[], set[asyncio.Task]],
    ) -> None:
        self.consumer = consumer
        self.state = state
        self.active_tasks = active_tasks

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
    registry = WorkerRegistry()
    workers = WorkerClient(registry)
    pending: set[asyncio.Task] = set()
    by_partition: dict[TopicPartition, asyncio.Task] = {}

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
    )
    consumer.subscribe(
        [os.getenv("KAFKA_INPUT_TOPIC", "model_analyse")], listener=listener
    )

    # Start management API server for worker registration
    from aiohttp import web
    management_app = create_management_app(registry)
    management_runner = web.AppRunner(management_app, handle_signals=False)
    await management_runner.setup()
    management_host = os.getenv("DISPATCHER_API_HOST", "0.0.0.0")
    management_port = int(os.getenv("DISPATCHER_API_PORT", "8080"))
    management_site = web.TCPSite(
        management_runner, host=management_host, port=management_port
    )
    await management_site.start()
    logger.info(
        "Dispatcher management API listening on %s:%s",
        management_host,
        management_port,
    )

    started = False
    await registry.start()
    await workers.start()
    try:
        await asyncio.wait_for(
            consumer.start(),
            timeout=float(os.getenv("KAFKA_STARTUP_TIMEOUT", "180")),
        )
        started = True
        logger.info("NexusAi Dispatcher started max_concurrent=%s", MAX_CONCURRENT)

        while not _shutdown.is_set():
            if state.rebalancing:
                await asyncio.sleep(0.1)
                continue
            if len(pending) >= MAX_CONCURRENT:
                await asyncio.wait(
                    pending, timeout=1, return_when=asyncio.FIRST_COMPLETED
                )
                continue

            batches = await consumer.getmany(
                timeout_ms=1000,
                max_records=MAX_CONCURRENT - len(pending),
            )
            for partition, messages in batches.items():
                if not messages:
                    continue
                existing = by_partition.get(partition)
                if existing is not None and not existing.done():
                    consumer.seek(partition, messages[0].offset)
                    consumer.pause(partition)
                    continue
                if existing is not None:
                    pending.discard(existing)
                    by_partition.pop(partition, None)

                consumer.pause(partition)
                epoch = state.epoch
                task = asyncio.create_task(
                    _process_partition(
                        partition, messages, consumer, workers, epoch, state
                    ),
                    name=f"partition-{partition.partition}-{messages[0].offset}",
                )
                pending.add(task)
                by_partition[partition] = task

                def remove(
                    completed: asyncio.Task,
                    topic_partition: TopicPartition = partition,
                ) -> None:
                    pending.discard(completed)
                    if by_partition.get(topic_partition) is completed:
                        by_partition.pop(topic_partition, None)

                task.add_done_callback(remove)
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
        await registry.stop()
        await management_runner.cleanup()
        await stop_producer()
        logger.info("NexusAi Dispatcher stopped")
