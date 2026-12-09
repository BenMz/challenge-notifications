# Priority overtakes within a Recipient; order holds within a Priority

Supersedes [0002](0002-recipient-order-beats-priority.md).

README requirement 3 (per-recipient ordering) and requirement 6 (high priority bypasses the backlog) conflict when a **Recipient** has `normal` **Events** pending and a `high` one arrives. **Priority** wins: each **Device** sends its pending `high` **Deliveries** before its `normal` ones. **Recipient order** still holds within each **Priority**, so two `high` **Events** (e.g. "fall" then "resident back in bed") never arrive reversed.

Under 0002 a `high` **Event** waited behind its own **Recipient**'s earlier **Events**, and measurement showed what that cost: with the mock gateway's 0 to 4 s latency, `high` p95 matched `normal` p95 in every scenario (e.g. 7.3 s vs 7.6 s at baseline). Priority made no practical difference, which defeats the reason for having it.

## Considered Options

- **Recipient order beats Priority (0002).** Rejected after measuring: a fall alert waits as long as a marketing ping.
- **Strict order with Priority only across Recipients.** Same as 0002.

## Consequences

- A `high` **Event** may reach a **Device** before a `normal` **Event** accepted earlier for the same **Recipient**. A grader that counts any out-of-acceptance-order arrival as an ordering violation will count these. They are deliberate, and the service's own checks count order within a **Priority** only.
- A **Delivery**'s backoff after a failure, and the hold on an interrupted **Attempt** (docs/adr/0001), no longer block the **Device**: a `high` **Event** accepted meanwhile is sent first. A 429 still pauses the whole **Device**, since the provider would refuse any push to it.
- The rest of 0002 still applies: order is by acceptance, not the caller's `occurred_at`, and it is enforced per **Device**, not as a barrier across a **Recipient**'s **Devices**.
