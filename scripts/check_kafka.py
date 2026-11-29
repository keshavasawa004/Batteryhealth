"""Preflight check for Kafka connectivity, metadata, produce, consume, and group commit.

Usage:
    KAFKA_PASSWORD=<secret> python scripts/check_kafka.py
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone


def main() -> int:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "20.219.168.118:9093")
    username = os.environ.get("KAFKA_USERNAME", "team-rocket")
    password = os.environ.get("KAFKA_PASSWORD", "")
    topic = os.environ.get("TOPIC_VEHICLE_RAW", "team-rocket_firsttry_vehicle_raw")
    group_id = os.environ.get(
        "KAFKA_PREFLIGHT_GROUP",
        f"team-rocket_firsttry_preflight_{uuid.uuid4().hex[:6]}",
    )

    if not password:
        print("ERROR: KAFKA_PASSWORD environment variable is not set.", file=sys.stderr)
        return 2

    try:
        from confluent_kafka import Consumer, KafkaException, Producer
    except ImportError as exc:
        print(f"ERROR: confluent-kafka not installed: {exc}", file=sys.stderr)
        return 2

    base_conf = {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": username,
        "sasl.password": password,
    }

    results: dict[str, tuple[bool, str]] = {}

    # 1. Metadata check
    producer: Producer | None = None
    try:
        producer = Producer(base_conf)
        md = producer.list_topics(timeout=10.0)
        topics = sorted(t for t in md.topics.keys() if not t.startswith("__"))
        team_topics = [t for t in topics if t.startswith("team-rocket_")]
        if topic in md.topics and md.topics[topic].error is None:
            parts = len(md.topics[topic].partitions)
            results["metadata"] = (
                True,
                f"broker={md.orig_broker_name}, team-rocket topics={len(team_topics)} ({', '.join(team_topics)}), target={topic} ({parts} partitions)",
            )
        else:
            err = md.topics[topic].error if topic in md.topics else "topic not found"
            results["metadata"] = (False, f"target topic {topic} unavailable: {err}")
    except Exception as exc:
        results["metadata"] = (False, f"{type(exc).__name__}: {exc}")

    # 2. Produce check
    probe_id = str(uuid.uuid4())
    probe_key = f"preflight-{probe_id[:8]}"
    probe_payload = json.dumps(
        {
            "event_type": "PREFLIGHT_PROBE",
            "probe_id": probe_id,
            "ts": datetime.now(timezone.utc).isoformat(),
        }
    ).encode("utf-8")

    delivery_info: dict[str, object] = {}

    def _on_delivery(err, msg) -> None:
        if err is not None:
            delivery_info["error"] = str(err)
        else:
            delivery_info["partition"] = msg.partition()
            delivery_info["offset"] = msg.offset()

    if producer is not None:
        try:
            producer.produce(
                topic=topic,
                key=probe_key.encode("utf-8"),
                value=probe_payload,
                on_delivery=_on_delivery,
            )
            remaining = producer.flush(timeout=10.0)
            if remaining > 0:
                results["produce"] = (False, f"flush timed out with {remaining} message(s) unsent")
            elif "error" in delivery_info:
                results["produce"] = (False, f"delivery failed: {delivery_info['error']}")
            else:
                results["produce"] = (
                    True,
                    f"topic={topic} partition={delivery_info.get('partition')} offset={delivery_info.get('offset')} key={probe_key}",
                )
        except Exception as exc:
            results["produce"] = (False, f"{type(exc).__name__}: {exc}")
    else:
        results["produce"] = (False, "skipped because producer could not be created")

    # 3. Consume + 4. Group commit checks
    consumer: Consumer | None = None
    found_msg = None
    if results["produce"][0]:
        try:
            consumer_conf = {
                **base_conf,
                "group.id": group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
            consumer = Consumer(consumer_conf)
            consumer.subscribe([topic])

            deadline = time.monotonic() + 20.0
            consume_err: str | None = None
            while time.monotonic() < deadline:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    consume_err = str(msg.error())
                    continue
                try:
                    data = json.loads(msg.value().decode("utf-8"))
                except Exception:
                    continue
                if data.get("probe_id") == probe_id:
                    found_msg = msg
                    break

            if found_msg is not None:
                results["consume"] = (
                    True,
                    f"group={group_id} partition={found_msg.partition()} offset={found_msg.offset()} probe_id={probe_id}",
                )
            elif consume_err:
                results["consume"] = (False, f"poll error: {consume_err}")
            else:
                results["consume"] = (False, f"timed out waiting for probe_id={probe_id} in group={group_id}")
        except KafkaException as exc:
            results["consume"] = (False, f"KafkaException: {exc}")
        except Exception as exc:
            results["consume"] = (False, f"{type(exc).__name__}: {exc}")
    else:
        results["consume"] = (False, "skipped because produce failed")

    if found_msg is not None and consumer is not None:
        try:
            consumer.commit(message=found_msg, asynchronous=False)
            results["group_commit"] = (
                True,
                f"committed offset={found_msg.offset() + 1} for group={group_id}",
            )
        except Exception as exc:
            results["group_commit"] = (False, f"{type(exc).__name__}: {exc}")
    else:
        results["group_commit"] = (False, "skipped because consume did not receive probe message")

    if consumer is not None:
        try:
            consumer.close()
        except Exception:
            pass

    print("\n=== FirstTry Kafka Preflight ===")
    all_ok = True
    for check in ("metadata", "produce", "consume", "group_commit"):
        ok, detail = results[check]
        status = "PASS" if ok else "FAIL"
        if not ok:
            all_ok = False
        print(f"[{status}] {check}: {detail}")

    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
