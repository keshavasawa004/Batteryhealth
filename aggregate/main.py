"""firsttry-aggregate: 60s tumbling-window KPI aggregator per site."""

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
from core.kpis import KpiAggregator
from core.schemas import AssuranceEvent, decode_json_bytes

logging.basicConfig(level=logging.INFO, format="%(asctime)s [aggregate] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def _assurance_from_dict(d: dict) -> AssuranceEvent:
    return AssuranceEvent(
        event_id=d["event_id"],
        session_id=d["session_id"],
        attempt_id=int(d["attempt_id"]),
        revision=int(d["revision"]),
        site_id=d["site_id"],
        vehicle_id=d["vehicle_id"],
        connector_id=d["connector_id"],
        diagnosis=d["diagnosis"],
        confidence=d["confidence"],
        offered_kw=float(d["offered_kw"]),
        requested_kw=float(d["requested_kw"]),
        delivered_kw=float(d["delivered_kw"]),
        recommended_action=d["recommended_action"],
        evidence_status=d["evidence_status"],
        baseline_would_dispatch=bool(d["baseline_would_dispatch"]),
        event_time=d["event_time"],
        emitted_at=d["emitted_at"],
    )


def step_memory(bus: InMemoryBus, agg: KpiAggregator, cfg: Config, now: float) -> None:
    for msg in bus.drain(cfg.topic_assurance):
        agg.add(_assurance_from_dict(msg.value))
    for kpi in agg.flush_closed(now):
        bus.publish(cfg.topic_kpis, kpi.site_id, kpi.to_dict(), timestamp=now)


def run_kafka(cfg: Config | None = None) -> None:
    from adapters.kafka_io import build_consumer, build_producer, produce_json

    cfg = cfg or Config.from_env()
    agg = KpiAggregator(window_s=cfg.kpi_window_s)
    group_id = f"{cfg.group_prefix}_aggregate"
    consumer = build_consumer(group_id, [cfg.topic_assurance])
    producer = build_producer()

    running = True

    def _stop(*_) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Started firsttry-aggregate group=%s", group_id)
    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            now = time.time()
            if msg is not None:
                if msg.error():
                    logger.error("Consumer error: %s", msg.error())
                else:
                    try:
                        data = decode_json_bytes(msg.value())
                        agg.add(_assurance_from_dict(data))
                    except Exception as exc:
                        logger.warning("Skipping invalid assurance event: %s", exc)
                    consumer.commit(message=msg, asynchronous=False)

            closed = agg.flush_closed(now)
            if closed:
                for kpi in closed:
                    produce_json(producer, cfg.topic_kpis, kpi.site_id, kpi.to_dict())
                producer.flush(5.0)
    finally:
        producer.flush(10.0)
        consumer.close()
        logger.info("Stopped firsttry-aggregate")


if __name__ == "__main__":
    run_kafka()
