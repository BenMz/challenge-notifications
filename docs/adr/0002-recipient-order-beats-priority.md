# Recipient order beats Priority within a Recipient

Status: superseded by [0005](0005-priority-overtakes-within-a-recipient.md).

README requirement 3 (per-recipient ordering) and requirement 6 (high priority bypasses the backlog) conflict when a **Recipient** has a `normal` **Event** pending and a `high` one arrives. **Recipient order** is kept: the `high` **Event** waits for that **Recipient**'s earlier **Events**, and **Priority** only decides which **Recipients** are served first across the service. A fall therefore never queues behind other users' backlog, only behind its own **Recipient**'s earlier **Events**, which are few.

## Considered Options

- **High-priority Events overtake within a Recipient.** Rejected: it breaks requirement 3, and it breaks it for exactly the Events where order matters most (e.g. "fall" then "resident back in bed" would arrive reversed).

- **Order by the caller's `occurred_at`.** Rejected: "A arrived before B" means the service accepted A first. Ordering by the caller's clock would mean holding every **Event** back to wait for stragglers, adding latency to all of them, and clocks drift and timestamps collide. `occurred_at` is kept for observability only.

## Consequences

**Recipient order** is enforced per **Device**, not as a barrier across the **Recipient**'s **Devices**: Event B goes to phone 1 as soon as A's **Delivery** to phone 1 is finished, even if A is still retrying on phone 2. A strict barrier would let one flaky phone hold up all the others.
