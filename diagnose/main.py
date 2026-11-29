"""firsttry-diagnose: evaluates correlated readings + stale ticks into assurance-events + dlq."""

from __future__ import annotations

import logging
import signal
import sys
import time
from pathlib import Path

_ROOT = str(Path(__file__).resolve().parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from adapters.memory_io import InMemoryBus
from core.config import Config
from core.schemas import (
    EventValidationError,
    decode_json_bytes,
    make_dlq_record,
    parse_correlated_event,
)
from core.session_state import SessionStateManager

logging.basicConfig(level=logging.INFO, format="%(asctime)s [diagnose] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def step_memory(bus: InMemoryBus, mgr: SessionStateManager, cfg: Config, now: float) -> None:
    for msg in bus.drain(cfg.topic_correlated):
        try:
            corr = parse_correlated_event(msg.value)
        except EventValidationError as exc:
            dlq = make_dlq_record(
                original_payload=msg.value,
                source_topic=cfg.topic_correlated,
                error_type=exc.error_type,
                error_message=exc.message,
                now=now,
            )
            bus.publish(cfg.topic_dlq, f"{cfg.topic_correlated}:{dlq.error_type}", dlq.to_dict(), timestamp=now)
            continue
        for ev in mgr.process_correlated(corr, now=now):
            bus.publish(cfg.topic_assurance, ev.session_id, ev.to_dict(), timestamp=now)

    for ev in mgr.tick(now):
        bus.publish(cfg.topic_assurance, ev.session_id, ev.to_dict(), timestamp=now)


def run_kafka(cfg: Config | None = None) -> None:
    from adapters.kafka_io import build_consumer, build_producer, produce_json

    cfg = cfg or Config.from_env()
    mgr = SessionStateManager(cfg)
    group_id = f"{cfg.group_prefix}_diagnose"
    consumer = build_consumer(group_id, [cfg.topic_correlated])
    producer = build_producer()

    running = True

    def _stop(*_) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Started firsttry-diagnose group=%s", group_id)
    last_tick = 0.0
    try:
        while running:
            msgs = consumer.consume(num_messages=500, timeout=1.0)
            now = time.time()
            emitted_any = False
            last_ok_msg = None

            for msg in msgs:
                if msg.error():
                    logger.error("Consumer error: %s", msg.error())
                    continue
                try:
                    data = decode_json_bytes(msg.value())
                    corr = parse_correlated_event(data)
                    for ev in mgr.process_correlated(corr, now=now):
                        produce_json(producer, cfg.topic_assurance, ev.session_id, ev.to_dict())
                        emitted_any = True
                except EventValidationError as exc:
                    raw_str = msg.value().decode("utf-8", errors="replace") if isinstance(msg.value(), bytes) else str(msg.value())
                    dlq = make_dlq_record(
                        original_payload=raw_str,
                        source_topic=cfg.topic_correlated,
                        error_type=exc.error_type,
                        error_message=exc.message,
                        now=now,
                    )
                    produce_json(producer, cfg.topic_dlq, f"{cfg.topic_correlated}:{dlq.error_type}", dlq.to_dict())
                    emitted_any = True
                last_ok_msg = msg

            if last_ok_msg is not None:
                remaining = producer.flush(5.0) if emitted_any else 0
                if remaining == 0:
                    consumer.commit(message=last_ok_msg, asynchronous=False)
                else:
                    logger.warning("Producer flush left %d message(s); skipping offset commit", remaining)

            # Run silent-stream stale tick at most once per second
            if now - last_tick >= 1.0:
                last_tick = now
                stale_events = mgr.tick(now)
                if stale_events:
                    for ev in stale_events:
                        produce_json(producer, cfg.topic_assurance, ev.session_id, ev.to_dict())
                    remaining_stale = producer.flush(5.0)
                    if remaining_stale > 0:
                        logger.warning("Stale tick flush left %d message(s) unsent", remaining_stale)
    finally:
        producer.flush(10.0)
        consumer.close()
        logger.info("Stopped firsttry-diagnose")


if __name__ == "__main__":
    run_kafka()
