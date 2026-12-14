# Re-send in-flight Deliveries after a crash, but only once they would have timed out

If the process dies while an **Attempt** is in flight, there is no way to tell whether the push will land. The push gateway does not deduplicate, and it keeps processing a push after the caller has gone: the mock records a `202` up to its maximum latency (4 s) after the service hung up. On restart, every **Delivery** that was in flight is therefore re-sent. At-least-once was chosen over at-most-once because a duplicate alert at 3 am costs trust, but a missed fall costs a resident.

To keep the duplicates rare, an interrupted **Delivery** is held until its **Attempt** would have timed out (attempt start + `ATTEMPT_TIMEOUT`) before it is re-sent. If the push did land, the gateway's delivery callback reaches the restarted instance during that hold and marks the **Delivery** **Delivered**, so nothing is re-sent.

## Considered Options

- **Re-send immediately on restart.** The first build did this. The crash test (1000 Events, `kill -9` mid-run) found 56 duplicates: every push in flight at the kill landed anyway and was then sent again.
- **Never re-send interrupted Deliveries (at-most-once).** Rejected: a push dropped at the moment of the crash would be lost, which breaks README requirement 5.

## Consequences

- Deliveries that were in flight at a crash wait up to `ATTEMPT_TIMEOUT` longer. Later **Deliveries** to the same **Device** wait behind them (**Recipient order**).
- Duplicates are still possible if a callback arrives while no instance is running, i.e. the restart takes longer than the gateway's latency plus its callback delay. The crash test with an immediate restart shows 0 duplicates in 3 runs.
- This relies on `ATTEMPT_TIMEOUT` being above the gateway's worst-case latency; the same assumption that makes timeout retries safe.
- The same hold applies without a crash to a network error after the request may have reached the gateway (a reset or closed connection, not a failed dial): the **Delivery** is not retried until its **Attempt** would have timed out, so a push that landed is confirmed by the callback instead of sent twice. A failed dial retries on the normal backoff, since the push never left.
- The hold is measured from the Attempt's stored start time, a wall-clock time, so it depends on the system clock across the restart. A clock that steps back would stretch the hold, so it is capped at `ATTEMPT_TIMEOUT` from when the worker picks the **Delivery** up. A clock that steps forward makes the hold look already over, and the **Delivery** is re-sent at once: the duplicate risk this hold removes comes back for **Attempts** in flight at the crash.
