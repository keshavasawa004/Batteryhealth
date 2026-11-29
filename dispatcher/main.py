"""Downstream dispatcher: idempotent driver notifications & technician ticket webhook."""

from __future__ import annotations

import logging
import signal
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

_ROOT = str(Path(__file__).resolve().parent.parent)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from core.config import Config
from core.dedupe import DedupeCache
from core.rules import creates_ticket
from core.schemas import DlqErrorType, decode_json_bytes, make_dlq_record

logging.basicConfig(level=logging.INFO, format="%(asctime)s [dispatcher] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@dataclass
class DispatchRecord:
    kind: str  # "ticket" | "driver_notification"
    event_id: str
    session_id: str
    diagnosis: str
    message: str


class DispatcherEngine:
    """Routes assurance events to driver notifications and ticketing webhook idempotently."""

    def __init__(
        self,
        *,
        ticket_sender: Callable[[dict[str, Any]], None] | None = None,
        driver_sender: Callable[[dict[str, Any]], None] | None = None,
        dlq_sender: Callable[[dict[str, Any]], None] | None = None,
        max_retries: int = 3,
        backoff_s: tuple[float, ...] = (0.5, 1.0, 2.0),
    ) -> None:
        self._seen_events = DedupeCache(max_size=50_000, ttl_s=3600.0)
        self._ticketed_attempts: set[tuple[str, int, str]] = set()
        self._last_driver_diag: dict[str, str] = {}
        self._ticket_sender = ticket_sender
        self._driver_sender = driver_sender
        self._dlq_sender = dlq_sender
        self._max_retries = max(1, max_retries)
        self._backoff_s = backoff_s
        self.tickets_created: list[dict[str, Any]] = []
        self.driver_notifications: list[dict[str, Any]] = []
        self.dlq_records: list[dict[str, Any]] = []

    def process_event(self, ev: dict[str, Any], now: float) -> list[DispatchRecord]:
        event_id = ev["event_id"]
        self._seen_events.evict_expired(now)
        if event_id in self._seen_events:
            return []

        records: list[DispatchRecord] = []
        delivery_failed = False
        session_id = ev["session_id"]
        attempt_id = int(ev["attempt_id"])
        diagnosis = ev["diagnosis"]
        confidence = ev.get("confidence", "MEDIUM")
        action = ev.get("recommended_action", "NONE")

        # 1. Driver notification: only on meaningful diagnosis changes; record only on success
        prev_diag = self._last_driver_diag.get(session_id)
        if diagnosis != prev_diag and diagnosis in (
            "VEHICLE_LIMITED",
            "DELIVERY_LOSS",
            "SUPPLY_LIMITED",
            "HEALTHY",
        ):
            msg = self._driver_message(diagnosis, ev)
            payload = {
                "event_id": event_id,
                "session_id": session_id,
                "vehicle_id": ev["vehicle_id"],
                "diagnosis": diagnosis,
                "message": msg,
            }
            driver_ok = True
            if self._driver_sender:
                try:
                    self._driver_sender(payload)
                except Exception as exc:
                    driver_ok = False
                    logger.warning("Driver notification failed for %s: %s", session_id, exc)
            if driver_ok:
                self._last_driver_diag[session_id] = diagnosis
                self.driver_notifications.append(payload)
                records.append(DispatchRecord("driver_notification", event_id, session_id, diagnosis, msg))

        # 2. Ticket webhook: ONLY for DELIVERY_LOSS or persistent (HIGH) SUPPLY_LIMITED.
        # NEVER for VEHICLE_LIMITED, HEALTHY, or UNKNOWN.
        should_ticket = creates_ticket(diagnosis, confidence)
        attempt_key = (session_id, attempt_id, diagnosis)
        if should_ticket and attempt_key not in self._ticketed_attempts:
            ticket_payload = {
                "event_id": event_id,
                "session_id": session_id,
                "attempt_id": attempt_id,
                "site_id": ev["site_id"],
                "connector_id": ev["connector_id"],
                "vehicle_id": ev["vehicle_id"],
                "diagnosis": diagnosis,
                "recommended_action": action,
                "offered_kw": ev["offered_kw"],
                "requested_kw": ev["requested_kw"],
                "delivered_kw": ev["delivered_kw"],
            }
            sent_ok, last_exc = self._send_ticket_with_retry(ticket_payload)
            if sent_ok:
                self._ticketed_attempts.add(attempt_key)
                self.tickets_created.append(ticket_payload)
                records.append(
                    DispatchRecord(
                        "ticket",
                        event_id,
                        session_id,
                        diagnosis,
                        f"Ticket created for {session_id}: {diagnosis}",
                    )
                )
            else:
                delivery_failed = True
                dlq_rec = make_dlq_record(
                    original_payload=ticket_payload,
                    source_topic="dispatcher",
                    error_type=DlqErrorType.TICKET_DELIVERY_FAILED,
                    error_message=f"Ticket delivery failed after {self._max_retries} attempts: {last_exc}",
                    now=now,
                ).to_dict()
                self.dlq_records.append(dlq_rec)
                if self._dlq_sender:
                    try:
                        self._dlq_sender(dlq_rec)
                    except Exception as dlq_exc:
                        logger.error("Failed to emit ticket DLQ record: %s", dlq_exc)

        if not delivery_failed:
            self._seen_events.seen_or_add(event_id, now)

        return records

    def _send_ticket_with_retry(self, payload: dict[str, Any]) -> tuple[bool, Exception | None]:
        if not self._ticket_sender:
            return True, None
        last_exc: Exception | None = None
        for attempt in range(self._max_retries):
            try:
                self._ticket_sender(payload)
                return True, None
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "Ticket send attempt %d/%d failed for %s: %s",
                    attempt + 1,
                    self._max_retries,
                    payload.get("session_id"),
                    exc,
                )
                if attempt + 1 < self._max_retries:
                    delay = self._backoff_s[min(attempt, len(self._backoff_s) - 1)]
                    time.sleep(delay)
        return False, last_exc

    @staticmethod
    def _driver_message(diagnosis: str, ev: dict[str, Any]) -> str:
        if diagnosis == "VEHICLE_LIMITED":
            return f"Charging at {ev['delivered_kw']} kW as requested by your vehicle's battery management system."
        if diagnosis == "DELIVERY_LOSS":
            return "Charger delivery issue detected; maintenance has been notified."
        if diagnosis == "SUPPLY_LIMITED":
            return f"Site power is currently limited to {ev['offered_kw']} kW."
        return f"Charging normally at {ev['delivered_kw']} kW."


def run_kafka(cfg: Config | None = None) -> None:
    import requests
    from adapters.kafka_io import build_consumer, build_producer, produce_json

    cfg = cfg or Config.from_env()
    group_id = f"{cfg.group_prefix}_dispatcher"
    consumer = build_consumer(group_id, [cfg.topic_assurance])
    producer = build_producer()

    def _send_ticket(payload: dict[str, Any]) -> None:
        resp = requests.post(cfg.ticket_webhook_url, json=payload, timeout=5.0)
        resp.raise_for_status()

    def _send_dlq(dlq_rec: dict[str, Any]) -> None:
        produce_json(producer, cfg.topic_dlq, f"dispatcher:{dlq_rec['error_type']}", dlq_rec)
        producer.flush(5.0)

    engine = DispatcherEngine(ticket_sender=_send_ticket, dlq_sender=_send_dlq)
    running = True

    def _stop(*_) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("Started dispatcher group=%s webhook=%s", group_id, cfg.ticket_webhook_url)
    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("Consumer error: %s", msg.error())
                continue
            try:
                ev = decode_json_bytes(msg.value())
                engine.process_event(ev, now=time.time())
            except Exception as exc:
                logger.exception("Dispatcher failed to process message: %s", exc)
            # Always commit: dispatcher errors should NOT stall the consumer group.
            # Problematic events are logged; a DLQ is out of scope for the dispatcher.
            try:
                consumer.commit(message=msg, asynchronous=False)
            except Exception as exc:
                logger.error("Dispatcher commit failed: %s", exc)
    finally:
        producer.flush(10.0)
        consumer.close()


if __name__ == "__main__":
    run_kafka()
