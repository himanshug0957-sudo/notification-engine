"""Template rendering + the dispatcher that ties everything together.

Pipeline for one event:
    event -> fan out to subscribed channels
          -> suppression check (DND / prefs / quiet hours / freq cap)
          -> render template (locale-aware)
          -> attempt delivery with retry + backoff
          -> success | DLQ

Rendering happens AFTER suppression on purpose: rendering costs CPU and a
suppressed notification is never seen, so there is no reason to pay for it.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field

from .delivery import (
    Channel,
    DeadLetterQueue,
    DeliveryAttempt,
    DeliveryStatus,
    FailureKind,
    Notification,
    NotificationChannel,
    RetryPolicy,
)
from .preferences import SuppressionEngine, SuppressionReason, UserPreferences


class MissingTemplateError(Exception):
    pass


class MissingVariableError(Exception):
    pass


@dataclass
class Template:
    event_type: str
    channel: Channel
    locale: str
    subject: str
    body: str


class TemplateRegistry:
    def __init__(self) -> None:
        self._t: dict[tuple[str, Channel, str], Template] = {}

    def register(self, t: Template) -> None:
        self._t[(t.event_type, t.channel, t.locale)] = t

    def resolve(self, event_type: str, channel: Channel, locale: str) -> Template:
        """Locale fallback chain: hi-IN -> hi -> en. A missing translation
        must degrade to a readable message, never to a crash."""
        for candidate in (locale, locale.split("-")[0], "en"):
            t = self._t.get((event_type, channel, candidate))
            if t:
                return t
        raise MissingTemplateError(f"{event_type}/{channel.value}/{locale}")

    def render(self, event_type: str, channel: Channel, locale: str, vars: dict) -> tuple[str, str]:
        t = self.resolve(event_type, channel, locale)
        try:
            return t.subject.format(**vars), t.body.format(**vars)
        except KeyError as e:
            # Fail loud. A notification reading "Your order for {symbol}"
            # reaching a customer is worse than not sending it.
            raise MissingVariableError(f"template var {e} missing for {event_type}") from e


@dataclass
class Event:
    event_type: str
    user_id: str
    vars: dict = field(default_factory=dict)
    priority: int = 5
    locale: str = "en"
    local_hour: int = 12
    id: str = field(default_factory=lambda: f"evt_{uuid.uuid4().hex[:12]}")


class Dispatcher:
    def __init__(
        self,
        channels: dict[Channel, NotificationChannel],
        templates: TemplateRegistry,
        suppression: SuppressionEngine | None = None,
        retry: RetryPolicy | None = None,
        dlq: DeadLetterQueue | None = None,
        sleep_fn=None,
    ) -> None:
        self.channels = channels
        self.templates = templates
        self.suppression = suppression or SuppressionEngine()
        self.retry = retry or RetryPolicy()
        self.dlq = dlq or DeadLetterQueue()
        # Injected so tests do not actually sleep through backoff.
        self._sleep = sleep_fn if sleep_fn is not None else time.sleep
        self.routes: dict[str, list[Channel]] = {}
        self.metrics = {
            "dispatched": 0, "sent": 0, "suppressed": 0,
            "dead_lettered": 0, "retries": 0, "total_backoff_s": 0.0,
        }
        self.suppression_breakdown: dict[str, int] = {}

    def route(self, event_type: str, channels: list[Channel]) -> None:
        self.routes[event_type] = channels

    def dispatch(self, ev: Event, prefs: UserPreferences, recipient: str = "user@x") -> list[Notification]:
        out = []
        for ch in self.routes.get(ev.event_type, [Channel.IN_APP]):
            out.append(self._one(ev, prefs, ch, recipient))
        self.metrics["dispatched"] += len(out)
        return out

    def _one(self, ev: Event, prefs: UserPreferences, ch: Channel, recipient: str) -> Notification:
        n = Notification(
            id=f"ntf_{uuid.uuid4().hex[:12]}",
            user_id=ev.user_id,
            event_type=ev.event_type,
            channel=ch,
            recipient=recipient,
            subject="",
            body="",
            priority=ev.priority,
        )

        reason = self.suppression.check(prefs, ev.event_type, ch, ev.priority, ev.local_hour)
        if reason is not SuppressionReason.NONE:
            n.status = DeliveryStatus.SUPPRESSED
            n.dlq_reason = reason.value
            self.metrics["suppressed"] += 1
            self.suppression_breakdown[reason.value] = (
                self.suppression_breakdown.get(reason.value, 0) + 1
            )
            return n

        try:
            n.subject, n.body = self.templates.render(ev.event_type, ch, ev.locale, ev.vars)
        except (MissingTemplateError, MissingVariableError) as e:
            self.dlq.push(n, f"TEMPLATE_ERROR:{type(e).__name__}")
            self.metrics["dead_lettered"] += 1
            return n

        transport = self.channels.get(ch)
        if transport is None:
            self.dlq.push(n, "NO_TRANSPORT")
            self.metrics["dead_lettered"] += 1
            return n

        for attempt_no in range(1, self.retry.max_attempts + 1):
            res = transport.send(n.recipient, n.subject, n.body)
            n.attempts.append(
                DeliveryAttempt(attempt_no, ch.value, res.ok, res.failure.value, time.time())
            )
            if res.ok:
                n.status = DeliveryStatus.SENT
                self.suppression.capper.record(ev.user_id)
                self.metrics["sent"] += 1
                return n

            if not self.retry.should_retry(attempt_no, res.failure):
                reason = (
                    "PERMANENT_FAILURE"
                    if res.failure is FailureKind.PERMANENT
                    else "RETRIES_EXHAUSTED"
                )
                self.dlq.push(n, reason)
                self.metrics["dead_lettered"] += 1
                return n

            wait = self.retry.backoff(attempt_no)
            n.attempts[-1].backoff_s = round(wait, 4)
            n.status = DeliveryStatus.RETRYING
            self.metrics["retries"] += 1
            self.metrics["total_backoff_s"] += wait
            self._sleep(wait)

        self.dlq.push(n, "RETRIES_EXHAUSTED")
        self.metrics["dead_lettered"] += 1
        return n

    def replay_dlq(self) -> dict:
        """Operator action after a provider recovers. Permanent failures are
        not replayed - the recipient is genuinely invalid."""
        items = self.dlq.drain()
        replayed = requeued = skipped = 0
        for n in items:
            if n.dlq_reason == "RETRIES_EXHAUSTED":
                transport = self.channels.get(n.channel)
                res = transport.send(n.recipient, n.subject, n.body)
                if res.ok:
                    n.status = DeliveryStatus.SENT
                    replayed += 1
                else:
                    self.dlq.push(n, n.dlq_reason)
                    requeued += 1
            else:
                self.dlq.push(n, n.dlq_reason)
                skipped += 1
        return {"replayed": replayed, "still_failing": requeued, "not_replayable": skipped}
