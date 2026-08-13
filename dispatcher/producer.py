from __future__ import annotations

import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaProducer

logger = logging.getLogger(__name__)

_producer: AIOKafkaProducer | None = None
_producer_lock = asyncio.Lock()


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


async def get_producer() -> AIOKafkaProducer:
    global _producer
    async with _producer_lock:
        if _producer is None:
            producer = AIOKafkaProducer(
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
                value_serializer=lambda value: json.dumps(
                    value, ensure_ascii=False
                ).encode("utf-8"),
                acks="all",
                enable_idempotence=True,
                compression_type="gzip",
                **_sasl_kwargs(),
            )
            await producer.start()
            _producer = producer
        return _producer


async def stop_producer() -> None:
    global _producer
    async with _producer_lock:
        if _producer is not None:
            try:
                await _producer.stop()
            finally:
                _producer = None


async def send_result(result: dict) -> None:
    producer = await get_producer()
    topic = os.getenv("KAFKA_RESULT_TOPIC", "model_analyse_result")
    timeout = float(os.getenv("KAFKA_SEND_TIMEOUT", "10"))
    try:
        await asyncio.wait_for(
            producer.send_and_wait(topic, result, key=None), timeout=timeout
        )
    except Exception:
        logger.exception("Result publish failed task_id=%s", result.get("taskId"))
        await stop_producer()
        raise
