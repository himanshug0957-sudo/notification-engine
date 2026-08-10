"""Suppression rules: preferences, DND, quiet hours, frequency caps.

Ordering here is a compliance decision, not a style choice. DND is a legal
register - it outranks everything the product wants. Then explicit user
preference. Then quiet hours. Then frequency caps.

The one carve-out: CRITICAL priority (margin call, fraud alert, OTP) bypasses
quiet hours and frequency caps, because suppressing "your position will be
liquidated in 10 minutes" to respect a 10pm cutoff causes real financial harm.
It still does NOT bypass a permanent DND registration on promotional channels.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum

from .delivery import Channel

CRITICAL_PRIORITY = 1


class SuppressionReason(str, Enum):
    NONE = "NONE"
    DND_REGISTERED = "DND_REGISTERED"
    CHANNEL_OPTED_OUT = "CHANNEL_OPTED_OUT"
    EVENT_OPTED_OUT = "EVENT_OPTED_OUT"
    QUIET_HOURS = "QUIET_HOURS"
    FREQUENCY_CAPPED = "FREQUENCY_CAPPED"


@dataclass
class UserPreferences:
    user_id: str
    enabled_channels: set = field(default_factory=lambda: set(Channel))
    muted_events: set = field(default_factory=set)
    quiet_start_hour: int = 22          # local hour, inclusive
    quiet_end_hour: int = 7             # local hour, exclusive
    quiet_hours_enabled: bool = True
    # promotional DND registration (TRAI-style register)
    dnd_promotional: bool = False
    max_per_hour: int = 10
    max_per_day: int = 40


# Transactional event types are never treated as promotional.
TRANSACTIONAL_EVENTS = {
    "ORDER_EXECUTED", "ORDER_REJECTED", "MARGIN_CALL", "PAYMENT_SUCCESS",
    "PAYMENT_FAILED", "OTP", "FRAUD_ALERT", "KYC_APPROVED", "KYC_REJECTED",
    "WITHDRAWAL_PROCESSED", "SETTLEMENT_CREDITED",
}


class FrequencyCapper:
    """Sliding-window counters per user. Deque of timestamps, evicted lazily -
    O(1) amortised and no background sweeper needed."""

    def __init__(self) -> None:
        self._hits: dict[str, deque] = {}
        self._lock = threading.Lock()

    def _evict(self, dq: deque, now: float, window: float) -> None:
        while dq and now - dq[0] > window:
            dq.popleft()

    def would_exceed(self, user_id: str, prefs: UserPreferences, now: float | None = None) -> bool:
        now = now or time.time()
        with self._lock:
            dq = self._hits.setdefault(user_id, deque())
            self._evict(dq, now, 86400)
            in_day = len(dq)
            in_hour = sum(1 for t in dq if now - t <= 3600)
            return in_hour >= prefs.max_per_hour or in_day >= prefs.max_per_day

    def record(self, user_id: str, now: float | None = None) -> None:
        now = now or time.time()
        with self._lock:
            self._hits.setdefault(user_id, deque()).append(now)

    def counts(self, user_id: str, now: float | None = None) -> dict:
        now = now or time.time()
        with self._lock:
            dq = self._hits.get(user_id, deque())
            return {
                "last_hour": sum(1 for t in dq if now - t <= 3600),
                "last_day": sum(1 for t in dq if now - t <= 86400),
            }


def in_quiet_hours(hour: int, prefs: UserPreferences) -> bool:
    """Handles the wrap-around case (22:00 -> 07:00 crosses midnight)."""
    s, e = prefs.quiet_start_hour, prefs.quiet_end_hour
    if s == e:
        return False
    if s < e:
        return s <= hour < e
    return hour >= s or hour < e


class SuppressionEngine:
    def __init__(self, capper: FrequencyCapper | None = None) -> None:
        self.capper = capper or FrequencyCapper()

    def check(
        self,
        prefs: UserPreferences,
        event_type: str,
        channel: Channel,
        priority: int,
        local_hour: int,
        now: float | None = None,
    ) -> SuppressionReason:
        is_transactional = event_type in TRANSACTIONAL_EVENTS
        is_critical = priority <= CRITICAL_PRIORITY

        # 1. DND register - promotional traffic only, no priority override
        if prefs.dnd_promotional and not is_transactional:
            return SuppressionReason.DND_REGISTERED

        # 2. explicit user choices
        if channel not in prefs.enabled_channels:
            return SuppressionReason.CHANNEL_OPTED_OUT
        if event_type in prefs.muted_events and not is_critical:
            return SuppressionReason.EVENT_OPTED_OUT

        # 3. quiet hours - critical alerts punch through
        if prefs.quiet_hours_enabled and not is_critical and in_quiet_hours(local_hour, prefs):
            return SuppressionReason.QUIET_HOURS

        # 4. frequency cap - critical alerts punch through
        if not is_critical and self.capper.would_exceed(prefs.user_id, prefs, now):
            return SuppressionReason.FREQUENCY_CAPPED

        return SuppressionReason.NONE
