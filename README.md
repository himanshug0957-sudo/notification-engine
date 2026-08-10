# Event-Driven Notification Engine

A fan-out notification system for financial events. Built to explore the reliability and
compliance problems that sit between "an event happened" and "the right person was told,
once, through a channel they consented to."

## Run it

```bash
python3 -m pytest tests/ -q          # 21 tests
python3 bench.py                     # measured results below
python3 -m pytest tests/ --cov=engine    # 93% coverage
```

## Pipeline

```
event
  |
  +--> fan out to routed channels (SMS / email / push / WhatsApp / in-app)
         |
         v
    [suppression]  DND -> preferences -> quiet hours -> frequency cap
         |                                    |
      passes                              suppressed (terminal)
         |
         v
    [render template]  locale fallback: hi-IN -> hi -> en
         |                    |
       ok               missing var -> DLQ (never ship a half-rendered message)
         |
         v
    [deliver]  retryable -> backoff + jitter -> retry
         |     permanent -> DLQ immediately, no retries burned
         v
       SENT                exhausted -> DLQ
```

Every notification ends in exactly one terminal state. A test asserts
`sent + suppressed + dead_lettered == dispatched` — nothing silently vanishes.

## Measured results

| Benchmark | Result |
|---|---|
| Coverage | 25 financial event types across 5 channels |
| Dispatch throughput | 69,997 notifications/sec, 14.3 µs each |
| Retry recovery (30% injected transient failures) | delivery 70% → 98.97%, DLQ rate 1.03% |
| DLQ replay after simulated outage | 400 of 400 recovered, zero permanent loss |
| Suppression engine (15,000 evaluated) | 82.2% suppressed under deliberately aggressive settings |
| Full jitter (10,000 failing clients) | 8,543 distinct retry instants instead of 1 |

The 82.2% suppression figure is a stress configuration — 25% of users on DND, caps as low
as 3/hour, events spread uniformly across all 24 hours. It demonstrates the rules are
enforced, not that a real product would drop 82% of its traffic.

## Design decisions

**Retryable and permanent failures are different.** Retrying a permanently invalid phone
number four times wastes provider quota, delays the DLQ signal, and tells the on-call
engineer nothing. Permanent failures go straight to the DLQ on attempt one.

**Full jitter, not plain exponential backoff.** Plain backoff makes every client that
failed together retry together — 10,000 clients wake at t=32s and hammer a provider that
is just recovering. Full jitter picks uniformly between 0 and the backoff ceiling.
Measured: 8,543 distinct retry instants instead of one synchronised spike.

**Suppression ordering is a compliance decision, not a style choice.** DND is a legal
register and outranks everything the product wants. Then explicit user preference. Then
quiet hours. Then frequency caps.

**Critical alerts bypass quiet hours and frequency caps — but never DND.** Suppressing
"your position liquidates in 10 minutes" to respect a 10pm cutoff causes real financial
harm. The obvious risk is that if anything can be marked critical, the caps become
decorative. So the bypass explicitly stops at DND: a legal register outranks product
urgency, and there is a test asserting exactly that.

**Render after suppression.** Rendering costs CPU and a suppressed notification is never
seen.

**A missing template variable dead-letters instead of sending.** "Your order for {symbol}
was filled" reaching a customer is worse than not sending. Fail loud, land in the DLQ,
get fixed. A test asserts the channel received nothing.

**Frequency caps use lazily-evicted deques.** O(1) amortised, no background sweeper.

## Known limitations

- **Mock channels only.** No real SMS/email/push provider integration. Deliberate: it
  makes the failure paths testable.
- **In-process, synchronous dispatch.** No broker. Production would put a real queue
  (SQS, Kafka) between ingestion and delivery so a slow provider cannot block the caller.
- **In-memory DLQ.** A restart loses it. Needs durable storage.
- **Retry is inline and blocking.** Real systems schedule the retry and release the
  worker rather than sleeping through the backoff.
- **Quiet hours take a pre-computed local hour** rather than resolving a timezone from
  the user profile.
- **No authentication, rate limiting, or metrics export.**

## Layout

```
engine/
  delivery.py      channels, retry policy, DLQ, delivery records
  preferences.py   DND, per-channel prefs, quiet hours, frequency caps
  dispatcher.py    templates, fan-out, the delivery loop
tests/             21 tests
bench.py           reproducible measurements
```
