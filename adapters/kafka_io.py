"""Thin Kafka I/O adapter using confluent-kafka with SASL_PLAINTEXT + SCRAM-SHA-512."""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Callable

logger = logging.getLogger(__name__)


def build_kafka_base_conf() -> dict[str, Any]:
    password = os.environ.get("KAFKA_PASSWORD", "")
    if not password:
        raise RuntimeError("KAFKA_PASSWORD environment variable is required for Kafka mode.")
    return {
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "20.219.168.118:9093"),
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": os.environ.get("KAFKA_USERNAME", "team-rocket"),
        "sasl.password": password,
    }


def build_producer(extra_conf: dict[str, Any] | None = None):
    from confluent_kafka import Producer

    conf = build_kafka_base_conf()
    conf.update({"acks": "all", "linger.ms": 5})
    if extra_conf:
        conf.update(extra_conf)
    return Producer(conf)


def build_consumer(
    group_id: str,
    topics: list[str],
    auto_offset_reset: str = "latest",
    extra_conf: dict[str, Any] | None = None,
):
    from confluent_kafka import Consumer

    conf = build_kafka_base_conf()
    conf.update(
        {
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": auto_offset_reset,
        }
    )
    if extra_conf:
        conf.update(extra_conf)
    consumer = Consumer(conf)
    consumer.subscribe(topics)
    return consumer


def _default_delivery_cb(err, msg) -> None:
    if err is not None:
        logger.error("Kafka delivery failed for topic=%s key=%s: %s", msg.topic(), msg.key(), err)


def produce_json(
    producer,
    topic: str,
    key: str,
    payload: dict[str, Any],
    on_delivery: Callable | None = None,
) -> None:
    encoded = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=encoded,
        on_delivery=on_delivery or _default_delivery_cb,
    )
    producer.poll(0)
