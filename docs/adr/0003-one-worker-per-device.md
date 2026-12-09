# One worker per Device, priority at the gateway limit

Each **Device** with pending **Deliveries** gets its own goroutine, which works through them `high` **Priority** first and in **Recipient order** within a **Priority** (docs/adr/0005), one **Attempt** at a time. All workers share a limit on concurrent gateway calls, and when it is full, workers whose next **Delivery** is `high` **Priority** get the next free slot first. This gives per-Device ordering and "one Attempt in flight per Delivery" by construction, with no locking, and a 429 only pauses the one Device it applies to.

## Considered Options

- **Shared worker pool pulling from a global priority queue.** Rejected: two workers could pick up consecutive **Deliveries** for the same **Device** and send them out of order, so it needs per-Device locks that recreate this design with more moving parts.
