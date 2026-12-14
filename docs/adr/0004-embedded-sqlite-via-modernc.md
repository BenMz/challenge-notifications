# Embedded SQLite (modernc.org/sqlite) as the only store

All state (**Events**, **Deliveries**, **Devices**, **Attempt** history) lives in one SQLite file in WAL mode with `synchronous=NORMAL`, opened through `database/sql` with the pure-Go `modernc.org/sqlite` driver. An embedded store was chosen because it is the lightest thing that survives `kill -9` (README requirement 5): graders need nothing but `go build`, and indexed SQL makes "what happened to event X" a single query. Throughput is not the constraint: the push gateway's 5 rps per token and multi-second tail latency bound throughput long before SQLite does.

## Considered Options

- **Redis (AOF, `appendfsync everysec`).** Considered for horizontal scaling past 10K events. Dropped for now: it is one more process for graders to run, and scaling out would also need each **Recipient** pinned to one worker to keep **Recipient order**, so it is not free. Revisit if a single instance is ever the bottleneck.
- **bbolt.** Pure-Go key-value store. Rejected: every index (by **Device**, by state, by `event_id`) would be hand-built, and each commit forces a disk sync (fsync) unless writes are batched.
- **`mattn/go-sqlite3`.** The fastest and most used driver, but it needs cgo, so a C compiler on every build machine and painful cross-compiles.
- **`ncruces/go-sqlite3`.** Real SQLite compiled to WebAssembly, run by wazero, with no cgo. Often faster than modernc and closer to upstream behaviour, but newer, with a smaller user base. **Worth trying** if modernc's write speed or build time becomes a problem: both drivers sit behind `database/sql`, so switching is an import change plus a benchmark.

## Consequences

- **One instance only.** The service cannot be scaled out without replacing the store.
- **Accepted modernc downsides:** writes are roughly 1.5–2× slower than C SQLite, the dependency is large, and the first `go build` is slow.
- **`synchronous=NORMAL` in WAL mode** survives a process crash but can lose the last few commits on a power cut or OS crash. That's the right trade-off for the stated requirement, not for real production.
- **One database connection** (`SetMaxOpenConns(1)`, `busy_timeout=5000`). SQLite allows one writer at a time, and most of the work here is writes (accepting Events, starting and finishing Attempts), so a pool would mostly trade queueing in Go for `SQLITE_BUSY` errors; one connection serialises queries in Go instead. WAL would let a pool run reads alongside the writer, which is the first thing to try if the store ever becomes the bottleneck. Measured cost: about 1 ms between a Device's pushes at p95 (`make bench`, see SUBMISSION.md), so it is not the bottleneck.
- **No retention or cleanup.** Every Event, Delivery and Attempt is kept forever. That's deliberate: storage is cheap at this scale, roughly a few MB per 10K **Events** including **Attempt** history, so a cleanup job would be complexity with no payoff in the challenge. A job that removes **Delivered** history older than N days is the obvious next step for production.
