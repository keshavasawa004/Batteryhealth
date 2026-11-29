"""firsttry-correlate: correlates vehicle_raw and evse_raw into correlated + dlq."""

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
from core.join import CorrelationEngine, CorrelationResult

logging.basicConfig(level=logging.INFO, format="%(asctime)s [correlate] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def _emit_memory(bus: InMemoryBus, cfg: Config, res: CorrelationResult, now: float) -> None:
    for corr in res.correlated:
        bus.publish(cfg.topic_correlated, corr.session_id, corr.to_dict(), timestamp=now)
    for dlq in res.dlq:
        dlq_key = f"{dlq.source_topic}:{dlq.error_type}"
        bus.publish(cfg.topic_dlq, dlq_key, dlq.to_dict(), timestamp=now)


def step_memory(bus: InMemoryBus, engine: CorrelationEngine, cfg: Config, now: float) -> None:
    for msg in bus.drain(cfg.topic_vehicle_raw):
        res = engine.process_vehicle_raw(msg.value, now=now, source_topic=cfg.topic_vehicle_raw)
        _emit_memory(bus, cfg, res, now)
    for msg in bus.drain(cfg.topic_evse_raw):
        res = engine.process_evse_raw(msg.value, now=now, source_topic=cfg.topic_evse_raw)
        _emit_memory(bus, cfg, res, now)
    tick_res = engine.tick(now)
    _emit_memory(bus, cfg, tick_res, now)


def run_kafka(cfg: Config | None = None) -> None:
    from adapters.kafka_io import build_consumer, build_producer, produce_json

    cfg = cfg or Config.from_env()
    engine = CorrelationEngine(cfg)
    group_id = f"{cfg.group_prefix}_correlate"
    consumer = build_consumer(group_id, [cfg.topic_vehicle_raw, cfg.topic_evse_raw])
    producer = build_producer()

    running = True

    def _stop(*_) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Started firsttry-correlate group=%s", group_id)
    last_tick = 0.0
    try:
        while running:
            msgs = consumer.consume(num_messages=500, timeout=1.0)
            now = time.time()
            last_ok_msg = None
            emitted_any = False

            for msg in msgs:
                if msg.error():
                    logger.error("Consumer error: %s", msg.error())
                    continue
                topic = msg.topic()
                if topic == cfg.topic_vehicle_raw:
                    res = engine.process_vehicle_raw(msg.value(), now=now, source_topic=topic)
                elif topic == cfg.topic_evse_raw:
                    res = engine.process_evse_raw(msg.value(), now=now, source_topic=topic)
                else:
                    res = CorrelationResult()

                for corr in res.correlated:
                    produce_json(producer, cfg.topic_correlated, corr.session_id, corr.to_dict())
                    emitted_any = True
                for dlq in res.dlq:
                    produce_json(producer, cfg.topic_dlq, f"{dlq.source_topic}:{dlq.error_type}", dlq.to_dict())
                    emitted_any = True
                last_ok_msg = msg

            if last_ok_msg is not None:
                remaining = producer.flush(5.0) if emitted_any else 0
                if remaining == 0:
                    consumer.commit(message=last_ok_msg, asynchronous=False)
                else:
                    logger.warning("Producer flush left %d message(s); skipping offset commit", remaining)

            if now - last_tick >= 1.0:
                last_tick = now
                tick_res = engine.tick(now)
                if tick_res.correlated or tick_res.dlq:
                    for corr in tick_res.correlated:
                        produce_json(producer, cfg.topic_correlated, corr.session_id, corr.to_dict())
                    for dlq_rec in tick_res.dlq:
                        produce_json(producer, cfg.topic_dlq, f"{dlq_rec.source_topic}:{dlq_rec.error_type}", dlq_rec.to_dict())
                    producer.flush(5.0)
                if int(now) % 30 == 0:
                    logger.debug("correlate state: %s", engine.state_counts)
    finally:
        producer.flush(10.0)
        consumer.close()
        logger.info("Stopped firsttry-correlate")


if __name__ == "__main__":
    run_kafka()
