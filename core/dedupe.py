"""Bounded LRU+TTL deduplication and per-entity sequence tracking (pure Python)."""

from __future__ import annotations

import logging
from collections import OrderedDict
from typing import Hashable

_log = logging.getLogger(__name__)


class DedupeCache:
    """Bounded LRU + TTL set for event_id deduplication."""

    def __init__(self, max_size: int = 50_000, ttl_s: float = 1800.0) -> None:
        if max_size < 1:
            raise ValueError("max_size must be >= 1")
        if ttl_s <= 0:
            raise ValueError("ttl_s must be > 0")
        self._max_size = max_size
        self._ttl_s = ttl_s
        self._seen: OrderedDict[str, float] = OrderedDict()

    def evict_expired(self, now: float) -> int:
        cutoff = now - self._ttl_s
        removed = 0
        while self._seen:
            _, ts = next(iter(self._seen.items()))
            if ts <= cutoff:
                self._seen.popitem(last=False)
                removed += 1
            else:
                break
        return removed

    def seen_or_add(self, event_id: str, now: float) -> bool:
        """Return True if event_id was already seen (and still within TTL); otherwise record and return False."""
        self.evict_expired(now)
        if event_id in self._seen:
            # Do NOT move_to_end: LRU order must reflect insertion time for TTL ordering.
            # Moving to end would delay eviction of replayed IDs.
            return True
        self._seen[event_id] = now
        if len(self._seen) > self._max_size:
            self._seen.popitem(last=False)
        return False

    def __len__(self) -> int:
        return len(self._seen)

    def __contains__(self, event_id: str) -> bool:
        return event_id in self._seen


class SeqTracker:
    """Tracks the highest accepted seq and timestamp per entity to detect regressions.

    A seq that goes backward while event_time moves FORWARD is treated as a source
    restart (new transaction / device reboot): the entry is accepted, the tracker resets
    for that entity, and ``seq_resets`` is incremented.  Only when BOTH seq and
    event_time regress is the event considered truly out-of-order and rejected.

    A TTL (``ttl_s``) is applied so that a long-idle entity does not block a legitimate
    new session starting at seq=1.
    """

    def __init__(self, max_entities: int = 50_000, ttl_s: float = 3600.0) -> None:
        self._max_entities = max_entities
        self._ttl_s = ttl_s
        # entity_key -> (max_seq, max_ts, inserted_at)
        self._last: OrderedDict[Hashable, tuple[int, float, float]] = OrderedDict()
        self.seq_resets: int = 0

    def check_and_update(
        self, entity_key: Hashable, seq: int, event_ts: float, now: float | None = None
    ) -> tuple[bool, str]:
        """Validate monotonic seq / non-regressing event_ts.

        Returns (accepted, reason).
          - accepted=True, reason='ok'          — normal event
          - accepted=True, reason='seq_restart' — source restart; tracker was reset
          - accepted=False, reason='out_of_order' — both seq AND ts regressed
        """
        wall = now if now is not None else event_ts

        prev = self._last.get(entity_key)

        # --- TTL eviction: expired entries are treated as brand-new ---
        if prev is not None:
            _, _, inserted_at = prev
            if wall - inserted_at > self._ttl_s:
                prev = None

        if prev is not None:
            prev_seq, prev_ts, _ = prev
            if seq <= prev_seq:
                if event_ts > prev_ts:
                    # Seq went backward but time moved forward → source restart
                    self.seq_resets += 1
                    _log.debug(
                        "SeqTracker: source restart detected for %r "
                        "(seq %d→%d, ts %.3f→%.3f); resetting tracker",
                        entity_key, prev_seq, seq, prev_ts, event_ts,
                    )
                    # fall through to record below
                else:
                    # Both seq and ts regressed → true out-of-order, reject
                    return False, "out_of_order"
            elif event_ts < prev_ts:
                # Seq advanced but ts went backward — also reject (ts regression)
                return False, "out_of_order"
            else:
                self._last.move_to_end(entity_key)
                self._last[entity_key] = (seq, event_ts, wall)
                return True, "ok"

        # New entity or post-TTL / post-restart path
        self._last[entity_key] = (seq, event_ts, wall)
        self._last.move_to_end(entity_key)
        if len(self._last) > self._max_entities:
            self._last.popitem(last=False)
        return True, "ok"

    def __len__(self) -> int:
        return len(self._last)
