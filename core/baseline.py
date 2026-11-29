"""Conventional NOC baseline rule: delivered_kw < X continuously for Y seconds (pure Python)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class _BaselineSession:
    low_since: float | None = None
    alerted: bool = False
    first_alert_at: float | None = None


class BaselineDetector:
    """Threshold-only NOC detector that never sees requested_kw or offered_kw."""

    def __init__(self, threshold_kw: float = 50.0, duration_s: float = 5.0) -> None:
        self.threshold_kw = threshold_kw
        self.duration_s = duration_s
        self._sessions: dict[str, _BaselineSession] = {}

    def update(self, session_id: str, delivered_kw: float, now: float) -> bool:
        """Return True if the baseline NOC rule recommends dispatch at `now`."""
        st = self._sessions.setdefault(session_id, _BaselineSession())
        if delivered_kw < self.threshold_kw:
            if st.low_since is None:
                st.low_since = now
            if now - st.low_since >= self.duration_s:
                if not st.alerted:
                    st.alerted = True
                    st.first_alert_at = now
                return True
            return st.alerted
        # Power recovered above threshold: reset continuity
        st.low_since = None
        st.alerted = False
        return False

    def first_alert_time(self, session_id: str) -> float | None:
        st = self._sessions.get(session_id)
        return st.first_alert_at if st else None

    def would_dispatch(self, session_id: str) -> bool:
        st = self._sessions.get(session_id)
        return st.alerted if st else False

    def evict_session(self, session_id: str) -> None:
        self._sessions.pop(session_id, None)
