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


if __name__ == "__main__":
    unittest.main()
