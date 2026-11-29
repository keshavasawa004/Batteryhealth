"""In-memory message bus adapter for tests and local harness (no Kafka)."""

from __future__ import annotations

import json
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class BusMessage:
    topic: str
    key: str
    value: dict[str, Any]
    timestamp: float


class InMemoryBus:
    """Thread-safe-enough single-process topic queue for unit tests and harness."""

    def __init__(self) -> None:
        self._topics: dict[str, deque[BusMessage]] = defaultdict(deque)
        self.history: dict[str, list[BusMessage]] = defaultdict(list)

    def publish(
        self,
        topic: str,
        key: str,
        value: dict[str, Any] | bytes | str,
        timestamp: float | None = None,
    ) -> BusMessage:
        if isinstance(value, (bytes, str)):
            raw = value.decode("utf-8") if isinstance(value, bytes) else value
            parsed = json.loads(raw)
        else:
            parsed = value
        msg = BusMessage(
            topic=topic,
            key=key,
            value=parsed,
            timestamp=time.time() if timestamp is None else timestamp,
        )
        self._topics[topic].append(msg)
        self.history[topic].append(msg)
        return msg

    def drain(self, topic: str) -> list[BusMessage]:
        q = self._topics[topic]
        items = list(q)
        q.clear()
        return items

    def peek(self, topic: str) -> list[BusMessage]:
        return list(self._topics[topic])

    def count(self, topic: str) -> int:
        return len(self._topics[topic])

    def clear(self) -> None:
        self._topics.clear()
        self.history.clear()
