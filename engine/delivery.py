"""Delivery layer: channels, retry, dead-letter queue.

The core idea: a notification is not "sent", it is *attempted*. Channels fail
(SMS provider 503, push token expired, WhatsApp rate limit). The engine's job
is to distinguish failures worth retrying from failures that never will be,
and to make sure nothing silently disappears in either case.

  RETRYABLE   -> exponential backoff with jitter, up to max_attempts.
  PERMANENT   -> straight to the DLQ, no retries burned.
  EXHAUSTED   -> retryable but ran out of attempts -> DLQ.

Jitter matters: without it, 10,000 notifications that failed together retry
together, and the recovering provider gets hit by a synchronised thundering
herd. Full jitter (random between 0 and the backoff ceiling) spreads them.
"""

from __future__ import annotations

import random
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class Channel(str, Enum):
    SMS = "SMS"
    EMAIL = "EMAIL"
    PUSH = "PUSH"
    WHATSAPP = "WHATSAPP"
    IN_APP = "IN_APP"


class DeliveryStatus(str, Enum):
    QUEUED = "QUEUED"
    SENT = "SENT"
    RETRYING = "RETRYING"
    DEAD_LETTERED = "DEAD_LETTERED"
    SUPPRESSED = "SUPPRESSED"


class FailureKind(str, Enum):
    NONE = "NONE"
    RETRYABLE = "RETRYABLE"      # provider 5xx, timeout, rate limited
    PERMANENT = "PERMANENT"      # invalid number, unsubscribed, bad token


@dataclass
class ChannelResult:
    ok: bool
    failure: FailureKind = FailureKind.NONE
    detail: str = ""


class NotificationChannel(ABC):
    name: Channel

    @abstractmethod
    def send(self, recipient: str, subject: str, body: str) -> ChannelResult:
        ...


class MockChannel(NotificationChannel):
    def __init__(
        self,
        name: Channel,
        retryable_rate: float = 0.0,
        permanent_rate: float = 0.0,
        seed: int | None = None,
        recover_after: int | None = None,
    ) -> None:
        self.name = name
        self.retryable_rate = retryable_rate
        self.permanent_rate = permanent_rate
        self._rng = random.Random(seed)
        self.attempts = 0
        self.delivered: list[tuple[str, str]] = []
        # If set, the channel starts failing and heals after N attempts -
        # models a provider outage that recovers.
        self.recover_after = recover_after

    def send(self, recipient: str, subject: str, body: str) -> ChannelResult:
        self.attempts += 1
        if self.recover_after is not None:
            if self.attempts <= self.recover_after:
                return ChannelResult(False, FailureKind.RETRYABLE, "provider down")
            self.delivered.append((recipient, subject))
            return ChannelResult(True)

        roll = self._rng.random()
        if roll < self.permanent_rate:
            return ChannelResult(False, FailureKind.PERMANENT, "invalid recipient")
        if roll < self.permanent_rate + self.retryable_rate:
            return ChannelResult(False, FailureKind.RETRYABLE, "provider 503")
        self.delivered.append((recipient, subject))
        return ChannelResult(True)


@dataclass
class DeliveryAttempt:
    attempt_no: int
    channel: str
    ok: bool
    failure: str
    at: float
    backoff_s: float = 0.0


@dataclass
class Notification:
    id: str
    user_id: str
    event_type: str
    channel: Channel
    recipient: str
    subject: str
    body: str
    priority: int = 5              # 1 = critical (margin call), 9 = marketing
    status: DeliveryStatus = DeliveryStatus.QUEUED
    attempts: list[DeliveryAttempt] = field(default_factory=list)
    dlq_reason: str = ""
    created_at: float = field(default_factory=time.time)


class DeadLetterQueue:
    def __init__(self) -> None:
        self._items: list[Notification] = []
        self._lock = threading.Lock()

    def push(self, n: Notification, reason: str) -> None:
        with self._lock:
            n.status = DeliveryStatus.DEAD_LETTERED
            n.dlq_reason = reason
            self._items.append(n)

    def drain(self) -> list[Notification]:
        with self._lock:
            items, self._items = self._items, []
            return items

    @property
    def size(self) -> int:
        return len(self._items)

    def by_reason(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for n in self._items:
            out[n.dlq_reason] = out.get(n.dlq_reason, 0) + 1
        return out


class RetryPolicy:
    """Exponential backoff with full jitter, capped."""

    def __init__(self, base: float = 0.1, cap: float = 30.0, max_attempts: int = 4,
                 jitter: bool = True, rng: random.Random | None = None) -> None:
        self.base = base
        self.cap = cap
        self.max_attempts = max_attempts
        self.jitter = jitter
        self._rng = rng or random.Random()

    def backoff(self, attempt_no: int) -> float:
        raw = min(self.cap, self.base * (2 ** (attempt_no - 1)))
        return self._rng.uniform(0, raw) if self.jitter else raw

    def should_retry(self, attempt_no: int, failure: FailureKind) -> bool:
        return failure is FailureKind.RETRYABLE and attempt_no < self.max_attempts
