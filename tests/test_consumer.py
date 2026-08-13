import asyncio
import importlib
import sys
import types
import unittest
from collections import namedtuple
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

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
_process_partition = consumer_module._process_partition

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


class PartitionProcessingTest(unittest.IsolatedAsyncioTestCase):
    async def test_publishes_result_before_committing_next_offset(self):
        events = []
        partition = TopicPartition("input", 0)
        message = SimpleNamespace(
            topic="input", partition=0, offset=10, value=b'{"id": 1}'
        )

        class Workers:
            async def process(self, _raw, _task_id):
                events.append("worker")
                return {"id": 1}

        class Consumer:
            def assignment(self):
                return {partition}

            async def commit(self, offsets):
                events.append(("commit", offsets[partition]))

            def resume(self, _partition):
                pass

        async def publish(_result):
            events.append("result")

        state = RebalanceEpoch()
        state.finish()
        with patch.object(consumer_module, "send_result", new=publish):
            await _process_partition(
                partition, [message], Consumer(), Workers(), state.epoch, state
            )

        self.assertEqual(["worker", "result", ("commit", 11)], events)

    async def test_failure_rewinds_current_offset_without_commit(self):
        partition = TopicPartition("input", 0)
        message = SimpleNamespace(
            topic="input", partition=0, offset=10, value=b'{"id": 1}'
        )

        class Workers:
            async def process(self, _raw, _task_id):
                raise RuntimeError("worker unavailable")

        class Consumer:
            def __init__(self):
                self.seek_offset = None
                self.commit = AsyncMock()

            def assignment(self):
                return {partition}

            def seek(self, _partition, offset):
                self.seek_offset = offset

            def resume(self, _partition):
                pass

        consumer = Consumer()
        state = RebalanceEpoch()
        state.finish()
        with (
            patch.object(consumer_module, "RETRY_BACKOFF", 0),
            self.assertLogs(consumer_module.logger, level="ERROR"),
        ):
            await _process_partition(
                partition, [message], consumer, Workers(), state.epoch, state
            )

        self.assertEqual(10, consumer.seek_offset)
        consumer.commit.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
