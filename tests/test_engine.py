import random

import pytest

from engine.delivery import (
    Channel,
    DeadLetterQueue,
    DeliveryStatus,
    FailureKind,
    MockChannel,
    RetryPolicy,
)
from engine.dispatcher import (
    Dispatcher,
    Event,
    MissingTemplateError,
    Template,
    TemplateRegistry,
)
from engine.preferences import (
    FrequencyCapper,
    SuppressionEngine,
    SuppressionReason,
    UserPreferences,
    in_quiet_hours,
)

NOSLEEP = lambda s: None


def registry():
    r = TemplateRegistry()
    for ch in Channel:
        r.register(Template("ORDER_EXECUTED", ch, "en",
                            "Order filled", "Your order for {symbol} filled at {price}."))
        r.register(Template("MARGIN_CALL", ch, "en",
                            "Margin call", "Deposit {amount} within {hours}h."))
        r.register(Template("PROMO_OFFER", ch, "en", "Offer", "Zero brokerage this week."))
    r.register(Template("ORDER_EXECUTED", Channel.SMS, "hi",
                        "Order pura hua", "{symbol} ka order {price} pe pura hua."))
    return r


def build(channels=None, retry=None, capper=None):
    chans = channels or {c: MockChannel(c, seed=1) for c in Channel}
    d = Dispatcher(chans, registry(),
                   SuppressionEngine(capper or FrequencyCapper()),
                   retry or RetryPolicy(base=0.001, max_attempts=4, jitter=False),
                   DeadLetterQueue(), sleep_fn=NOSLEEP)
    d.route("ORDER_EXECUTED", [Channel.SMS, Channel.PUSH, Channel.IN_APP])
    d.route("MARGIN_CALL", [Channel.SMS, Channel.WHATSAPP])
    d.route("PROMO_OFFER", [Channel.EMAIL])
    return d, chans


def prefs(**kw):
    return UserPreferences(user_id=kw.pop("user_id", "u1"), **kw)


# ---------------- fan-out ----------------

def test_event_fans_out_to_all_routed_channels():
    d, chans = build()
    ns = d.dispatch(Event("ORDER_EXECUTED", "u1", {"symbol": "TCS", "price": "3400"}), prefs())
    assert len(ns) == 3
    assert all(n.status is DeliveryStatus.SENT for n in ns)
    assert chans[Channel.SMS].delivered[0][1] == "Order filled"


# ---------------- suppression ----------------

def test_opted_out_channel_suppressed():
    d, _ = build()
    p = prefs(enabled_channels={Channel.IN_APP})
    ns = d.dispatch(Event("ORDER_EXECUTED", "u1", {"symbol": "X", "price": "1"}), p)
    sent = [n for n in ns if n.status is DeliveryStatus.SENT]
    assert len(sent) == 1 and sent[0].channel is Channel.IN_APP


def test_quiet_hours_suppress_normal_priority():
    d, _ = build()
    ev = Event("ORDER_EXECUTED", "u1", {"symbol": "X", "price": "1"}, priority=5, local_hour=23)
    ns = d.dispatch(ev, prefs())
    assert all(n.dlq_reason == SuppressionReason.QUIET_HOURS.value for n in ns)


def test_critical_alert_bypasses_quiet_hours():
    """A margin call at 3am must go out. This is the carve-out."""
    d, _ = build()
    ev = Event("MARGIN_CALL", "u1", {"amount": "50000", "hours": "2"}, priority=1, local_hour=3)
    ns = d.dispatch(ev, prefs())
    assert all(n.status is DeliveryStatus.SENT for n in ns)


def test_dnd_blocks_promotional_only():
    d, _ = build()
    p = prefs(dnd_promotional=True)
    promo = d.dispatch(Event("PROMO_OFFER", "u1", {}), p)
    assert promo[0].dlq_reason == SuppressionReason.DND_REGISTERED.value

    txn = d.dispatch(Event("ORDER_EXECUTED", "u1", {"symbol": "X", "price": "1"}), p)
    assert all(n.status is DeliveryStatus.SENT for n in txn)


def test_dnd_not_bypassed_by_priority():
    """Marking marketing as 'critical' must not defeat a legal register."""
    d, _ = build()
    p = prefs(dnd_promotional=True)
    ns = d.dispatch(Event("PROMO_OFFER", "u1", {}, priority=1), p)
    assert ns[0].dlq_reason == SuppressionReason.DND_REGISTERED.value


def test_quiet_hours_wraparound():
    p = prefs(quiet_start_hour=22, quiet_end_hour=7)
    assert in_quiet_hours(23, p) and in_quiet_hours(2, p) and in_quiet_hours(6, p)
    assert not in_quiet_hours(7, p) and not in_quiet_hours(15, p)


def test_frequency_cap_enforced():
    d, _ = build()
    p = prefs(max_per_hour=3, max_per_day=100)
    d.route("PROMO_OFFER", [Channel.EMAIL])
    results = [d.dispatch(Event("PROMO_OFFER", "u1", {}), p)[0] for _ in range(6)]
    sent = sum(1 for n in results if n.status is DeliveryStatus.SENT)
    capped = sum(1 for n in results if n.dlq_reason == SuppressionReason.FREQUENCY_CAPPED.value)
    assert sent == 3 and capped == 3


def test_critical_bypasses_frequency_cap():
    capper = FrequencyCapper()
    for _ in range(50):
        capper.record("u1")
    d, _ = build(capper=capper)
    ns = d.dispatch(
        Event("MARGIN_CALL", "u1", {"amount": "1", "hours": "1"}, priority=1), prefs(max_per_hour=2)
    )
    assert all(n.status is DeliveryStatus.SENT for n in ns)


# ---------------- retry + DLQ ----------------

def test_retryable_failure_retries_then_succeeds():
    """Provider is down for 2 attempts, heals on the 3rd."""
    ch = MockChannel(Channel.SMS, recover_after=2)
    d, _ = build(channels={Channel.SMS: ch}, retry=RetryPolicy(base=0.001, max_attempts=4, jitter=False))
    d.route("MARGIN_CALL", [Channel.SMS])
    n = d.dispatch(Event("MARGIN_CALL", "u1", {"amount": "1", "hours": "1"}, priority=1), prefs())[0]
    assert n.status is DeliveryStatus.SENT
    assert len(n.attempts) == 3


def test_permanent_failure_skips_retries():
    ch = MockChannel(Channel.SMS, permanent_rate=1.0)
    d, _ = build(channels={Channel.SMS: ch})
    d.route("MARGIN_CALL", [Channel.SMS])
    n = d.dispatch(Event("MARGIN_CALL", "u1", {"amount": "1", "hours": "1"}, priority=1), prefs())[0]
    assert n.status is DeliveryStatus.DEAD_LETTERED
    assert n.dlq_reason == "PERMANENT_FAILURE"
    assert len(n.attempts) == 1, "permanent failure must not burn retries"


def test_exhausted_retries_go_to_dlq():
    ch = MockChannel(Channel.SMS, retryable_rate=1.0)
    d, _ = build(channels={Channel.SMS: ch}, retry=RetryPolicy(base=0.001, max_attempts=4, jitter=False))
    d.route("MARGIN_CALL", [Channel.SMS])
    n = d.dispatch(Event("MARGIN_CALL", "u1", {"amount": "1", "hours": "1"}, priority=1), prefs())[0]
    assert n.status is DeliveryStatus.DEAD_LETTERED
    assert n.dlq_reason == "RETRIES_EXHAUSTED"
    assert len(n.attempts) == 4
    assert d.dlq.size == 1


def test_backoff_grows_exponentially():
    r = RetryPolicy(base=1.0, cap=100, jitter=False)
    assert [r.backoff(i) for i in (1, 2, 3, 4)] == [1.0, 2.0, 4.0, 8.0]


def test_backoff_respects_cap():
    r = RetryPolicy(base=1.0, cap=5.0, jitter=False)
    assert r.backoff(10) == 5.0


def test_jitter_spreads_retries():
    """Without jitter every client retries at the same instant."""
    r = RetryPolicy(base=10.0, cap=100, jitter=True, rng=random.Random(0))
    vals = [r.backoff(3) for _ in range(200)]
    assert len(set(vals)) > 150
    assert all(0 <= v <= 40.0 for v in vals)


def test_dlq_replay_after_recovery():
    ch = MockChannel(Channel.SMS, recover_after=4)
    d, _ = build(channels={Channel.SMS: ch}, retry=RetryPolicy(base=0.001, max_attempts=4, jitter=False))
    d.route("MARGIN_CALL", [Channel.SMS])
    n = d.dispatch(Event("MARGIN_CALL", "u1", {"amount": "1", "hours": "1"}, priority=1), prefs())[0]
    assert n.status is DeliveryStatus.DEAD_LETTERED
    out = d.replay_dlq()
    assert out["replayed"] == 1


def test_permanent_failures_not_replayed():
    ch = MockChannel(Channel.SMS, permanent_rate=1.0)
    d, _ = build(channels={Channel.SMS: ch})
    d.route("MARGIN_CALL", [Channel.SMS])
    d.dispatch(Event("MARGIN_CALL", "u1", {"amount": "1", "hours": "1"}, priority=1), prefs())
    out = d.replay_dlq()
    assert out["replayed"] == 0 and out["not_replayable"] == 1


# ---------------- templates ----------------

def test_locale_fallback():
    r = registry()
    hi = r.resolve("ORDER_EXECUTED", Channel.SMS, "hi-IN")
    assert "pura hua" in hi.body
    en = r.resolve("ORDER_EXECUTED", Channel.PUSH, "hi-IN")
    assert en.locale == "en", "must fall back, not crash"


def test_missing_variable_dead_letters_not_sends():
    d, chans = build()
    d.route("ORDER_EXECUTED", [Channel.SMS])
    n = d.dispatch(Event("ORDER_EXECUTED", "u1", {"symbol": "TCS"}), prefs())[0]
    assert n.status is DeliveryStatus.DEAD_LETTERED
    assert n.dlq_reason.startswith("TEMPLATE_ERROR")
    assert chans[Channel.SMS].delivered == [], "half-rendered message must never ship"


def test_unknown_template_raises():
    with pytest.raises(MissingTemplateError):
        registry().resolve("NO_SUCH_EVENT", Channel.SMS, "en")


# ---------------- accounting ----------------

def test_every_notification_is_accounted_for():
    """Nothing may vanish: sent + suppressed + dead-lettered == dispatched."""
    ch = {c: MockChannel(c, retryable_rate=0.3, permanent_rate=0.1, seed=5) for c in Channel}
    d, _ = build(channels=ch, retry=RetryPolicy(base=0.0001, max_attempts=3, jitter=False))
    p = prefs(max_per_hour=1000, max_per_day=10000)
    for i in range(200):
        d.dispatch(Event("ORDER_EXECUTED", f"u{i}", {"symbol": "X", "price": "1"}, local_hour=12), p)
    m = d.metrics
    assert m["sent"] + m["suppressed"] + m["dead_lettered"] == m["dispatched"]
