import asyncio
import importlib
import sys
import types
import unittest
from collections import namedtuple
from types import SimpleNamespace
from unittest.mock import patch

aiokafka = types.ModuleType("aiokafka")
aiokafka.AIOKafkaConsumer = object
aiokafka.AIOKafkaProducer = object
abc = types.ModuleType("aiokafka.abc")
abc.ConsumerRebalanceListener = object
errors = types.ModuleType("aiokafka.errors")
for name in (
    "CommitFailedError",
    "IllegalGenerationError",
    "IllegalStateError",
    "UnknownMemberIdError",
):
    setattr(errors, name, type(name, (Exception,), {}))
structs = types.ModuleType("aiokafka.structs")
structs.TopicPartition = namedtuple("TopicPartition", "topic partition")

with patch.dict(
    sys.modules,
    {
        "aiokafka": aiokafka,
        "aiokafka.abc": abc,
        "aiokafka.errors": errors,
        "aiokafka.structs": structs,
    },
):
    consumer_module = importlib.import_module("dispatcher.consumer")

RebalanceEpoch = consumer_module.RebalanceEpoch
TopicPartition = structs.TopicPartition


class RebalanceEpochTest(unittest.TestCase):
    def test_old_work_stays_invalid_after_reassignment(self):
        state = RebalanceEpoch()
        state.finish()
        old_epoch = state.epoch

        self.assertTrue(state.valid(old_epoch))
        state.begin()
        state.finish()
        self.assertFalse(state.valid(old_epoch))
        self.assertTrue(state.valid(state.epoch))


class RebalanceTrackerTest(unittest.IsolatedAsyncioTestCase):
    async def test_revoke_clears_old_partition_trackers(self):
        partition = TopicPartition("input", 0)
        trackers = {partition: consumer_module.PartitionTracker()}
        state = RebalanceEpoch()
        state.finish()
        listener = consumer_module.DispatcherRebalanceListener(
            SimpleNamespace(), state, lambda: set(), trackers.clear
        )

        await listener.on_partitions_revoked({partition})

        self.assertEqual({}, trackers)


class PartitionTrackerTest(unittest.IsolatedAsyncioTestCase):
    async def test_out_of_order_completion_commits_only_completed_prefix(self):
        tracker = consumer_module.PartitionTracker()
        tracker.add(10)
        tracker.add(11)
        committed = []

        async def commit(offset):
            committed.append(offset)
            return True

        await tracker.mark_done(11, commit)
        self.assertEqual([], committed)
        await tracker.mark_done(10, commit)
        self.assertEqual([12], committed)

    async def test_offset_gaps_follow_fetch_order_not_integer_sequence(self):
        tracker = consumer_module.PartitionTracker()
        for offset in (10, 12, 15):
            tracker.add(offset)
        committed = []

        async def commit(offset):
            committed.append(offset)
            return True

        await tracker.mark_done(10, commit)
        await tracker.mark_done(15, commit)
        await tracker.mark_done(12, commit)

        self.assertEqual([11, 16], committed)


class ConcurrentMessageProcessingTest(unittest.IsolatedAsyncioTestCase):
    async def test_successful_task_logs_dispatch_and_completion(self):
        partition = TopicPartition("input", 0)
        message = SimpleNamespace(
            topic="input", partition=0, offset=10, value=b'{"id": 1}'
        )

        class Workers:
            async def process(self, _raw, _task_id):
                return {"id": 1}

        class Consumer:
            def assignment(self):
                return {partition}

            async def commit(self, _offsets):
                return None

        async def publish(_result):
            return None

        tracker = consumer_module.PartitionTracker()
        tracker.add(10)
        state = RebalanceEpoch()
        state.finish()

        with (
            patch.object(consumer_module, "send_result", new=publish),
            self.assertLogs(consumer_module.logger, level="INFO") as logs,
        ):
            await consumer_module._process_message(
                message,
                partition,
                Consumer(),
                Workers(),
                tracker,
                state.epoch,
                state,
            )

        output = "\n".join(logs.output)
        self.assertIn("Task dispatched task_id=input:0:10", output)
        self.assertIn(
            "Task completed task_id=input:0:10 result_published=true "
            "commit_advanced=true",
            output,
        )

    async def test_result_publish_retry_does_not_repeat_inference(self):
        partition = TopicPartition("input", 0)
        message = SimpleNamespace(
            topic="input", partition=0, offset=10, value=b'{"id": 1}'
        )
        worker_calls = 0
        publish_calls = 0

        class Workers:
            async def process(self, _raw, _task_id):
                nonlocal worker_calls
                worker_calls += 1
                return {"id": 1}

        class Consumer:
            def assignment(self):
                return {partition}

            async def commit(self, _offsets):
                return None

        async def publish(_result):
            nonlocal publish_calls
            publish_calls += 1
            if publish_calls == 1:
                raise RuntimeError("result kafka unavailable")

        tracker = consumer_module.PartitionTracker()
        tracker.add(10)
        state = RebalanceEpoch()
        state.finish()

        with (
            patch.object(consumer_module, "send_result", new=publish),
            patch.object(consumer_module, "RETRY_BACKOFF", 0),
        ):
            await consumer_module._process_message(
                message,
                partition,
                Consumer(),
                Workers(),
                tracker,
                state.epoch,
                state,
            )

        self.assertEqual(1, worker_calls)
        self.assertEqual(2, publish_calls)


class BackpressureTest(unittest.TestCase):
    def test_pause_at_high_watermark_and_resume_at_low_watermark(self):
        self.assertTrue(consumer_module._next_pause_state(448, False))
        self.assertTrue(consumer_module._next_pause_state(400, True))
        self.assertFalse(consumer_module._next_pause_state(360, True))


class PartitionFairnessTest(unittest.IsolatedAsyncioTestCase):
    async def run_backlogged_dispatcher(
        self, partition_count, capacity, active=None, stop_after=None,
        reassign_to=None,
    ):
        partitions = [TopicPartition("input", i) for i in range(partition_count)]
        remaining = {p: 1600 if active is None or p.partition in active else 0
                     for p in partitions}
        offsets = dict.fromkeys(partitions, 0)
        received = []
        shutdown = asyncio.Event()

        async def no_op(*_args):
            return None

        class Consumer:
            def __init__(self, **_kwargs):
                self.reassigned = False

            def subscribe(self, _topics, listener):
                self.listener = listener

            async def start(self):
                await self.listener.on_partitions_assigned(set(partitions))

            def assignment(self):
                return set(partitions)

            def pause(self, *_partitions):
                pass

            def resume(self, *_partitions):
                pass

            async def getmany(self, *selected, timeout_ms, max_records):
                if reassign_to is not None and not self.reassigned:
                    self.reassigned = True
                    await self.listener.on_partitions_revoked(set(partitions))
                    partitions[:] = [TopicPartition("input", i) for i in reassign_to]
                    remaining.update(dict.fromkeys(partitions, 1600))
                    offsets.update(dict.fromkeys(partitions, 0))
                    await self.listener.on_partitions_assigned(set(partitions))
                    return {}
                # Mirror aiokafka's insertion-order draining of buffered partitions.
                batches = {}
                for p in selected or partitions:
                    count = min(max_records, remaining[p])
                    if count:
                        batches[p] = [SimpleNamespace(
                            topic=p.topic, partition=p.partition, offset=offset,
                            value=b'{"id": 1}',
                        ) for offset in range(offsets[p], offsets[p] + count)]
                        offsets[p] += count
                        remaining[p] -= count
                        max_records -= count
                    if max_records == 0:
                        break
                return batches

            commit = stop = no_op

        class Workers:
            start = close = no_op

            async def process(self, _raw, task_id):
                received.append(task_id)
                if len(received) == (stop_after or capacity):
                    shutdown.set()
                return {"id": 1}

        pool = SimpleNamespace(start=no_op, stop=no_op)
        with (
            patch.object(consumer_module, "AIOKafkaConsumer", Consumer),
            patch.object(consumer_module, "WorkerPool", lambda: pool),
            patch.object(consumer_module, "WorkerClient", lambda _pool: Workers()),
            patch.object(consumer_module, "_register_signals", lambda: None),
            patch.object(consumer_module, "_shutdown", shutdown),
            patch.object(consumer_module, "MAX_CONCURRENT", capacity),
            patch.object(consumer_module, "LOW_WATERMARK", capacity - 1),
            patch.object(consumer_module, "send_result", no_op),
            patch.object(consumer_module, "stop_producer", no_op),
        ):
            await asyncio.wait_for(consumer_module.run_dispatcher(), timeout=5)
        return [int(task_id.split(":")[1]) for task_id in received]

    async def test_all_backlogged_partitions_share_first_in_flight_window(self):
        received = await self.run_backlogged_dispatcher(20, 180)

        self.assertEqual(set(range(20)), set(received))
        self.assertEqual([9] * 20, [received.count(p) for p in range(20)])

    async def test_small_window_rotates_instead_of_refilling_first_partition(self):
        received = await self.run_backlogged_dispatcher(20, 3)

        self.assertEqual([0, 1, 2], received)

    async def test_rotation_continues_when_completed_tasks_free_slots(self):
        received = await self.run_backlogged_dispatcher(20, 3, stop_after=23)

        self.assertEqual(list(range(20)) + [0, 1, 2], received)

    async def test_empty_partitions_do_not_waste_available_slots(self):
        received = await self.run_backlogged_dispatcher(20, 180, active={7})

        self.assertEqual([7] * 180, received)

    async def test_reassignment_rotates_only_newly_assigned_partitions(self):
        received = await self.run_backlogged_dispatcher(
            20, 6, reassign_to=[40, 41],
        )

        self.assertEqual([40] * 3 + [41] * 3, received)


if __name__ == "__main__":
    unittest.main()
