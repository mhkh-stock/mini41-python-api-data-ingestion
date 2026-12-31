# Method - API ingestion that survives a bad day (SAMPLE pack)

## The five mechanisms, and why each exists

**1. Cursor pagination.** Offset pagination breaks when rows are
inserted mid-scan (pages shift, records repeat or vanish). A cursor
("give me what comes after X") is stable under inserts. The client
follows `next_cursor` until `has_more` is false, and guards against
the two server bugs that hang pipelines: a cursor that loops back to
itself, and `has_more=true` with a null cursor. Page size 25 here is
deliberately small so 133 records span 6 pages and failures can be
planted mid-stream.

**2. Retries with exponential backoff + jitter.** Transient failures
(5xx, connection drops, a truncated body) usually clear in seconds.
Retrying instantly hammers a struggling server and, across many
clients, synchronises into a thundering herd - hence backoff that
doubles each attempt (`0.05 * 2^attempt` seconds here, scaled down
for a demo; production bases are typically 0.5-2s) plus random
jitter. The jitter RNG is seeded in this pack so the recorded waits
are reproducible and checkable; production would not seed it.
Retries are capped (5) and only for retryable failures - a 400/401/
404 will still be wrong in 30 seconds, so it fails fast and loud.

**3. Rate limits: honour `Retry-After`.** A 429 is the server telling
you exactly how long to wait; ignoring it risks longer bans. The
client waits the stated seconds, but caps the wait (5s here) so a
buggy or hostile `Retry-After: 86400` cannot stall the pipeline
forever - past the cap, failing the run and alerting beats sleeping
for a day. Both planted 429s are proven honoured in
`outputs/http_attempts_SAMPLE.csv` (wait = 1.0s, twice).

**4. Incremental loads with a watermark.** Re-pulling everything
daily wastes quota and time. The pipeline stores a watermark (max
`updated_at` of valid records loaded) and next run asks only for
`since=<watermark>`: run 2 moves 33 records instead of 166. Two
honest caveats: watermark loads miss upstream hard deletes and
changes that do not bump `updated_at` (pair with periodic full
reconciliation), and the watermark must only advance over data
actually committed - here it is written in the same transaction as
the load and the run log.

**5. Idempotent upserts + dead-letter queue.** Exactly-once delivery
does not exist; the achievable goal is exactly-once *effect*. The
upsert keys on `order_id`, and a SHA-256 content hash of the business
fields decides insert vs update vs unchanged - so duplicates,
re-sends and full replays converge to the same table (run 3 proves
it: 0 inserts, 0 updates). `updated_at` is excluded from the hash so
a timestamp-only touch is not a fake "update". Records that fail
validation are quarantined to `dead_letter` with a specific reason
and the raw payload - never silently dropped, never allowed to
overwrite a good row (the planted negative-amount update to
ORD-0010) - and deduplicated on replay via `times_seen`, so the DLQ
stays a worklist instead of a pile.

## Failure catalogue exercised

| Failure | Where planted | Defence proven |
|---|---|---|
| 429 + `Retry-After` | v1 page 2, v2 page 1 | wait honoured, then success |
| 500 x2, 503 x1 | v1 page 3, v2 page 2 | backoff grows, then success |
| Malformed JSON body | v1 page 4 | treated as retryable, then success |
| Exact duplicates | v1 payload | counted unchanged, one row |
| Late updates | v2 delta | updated in place, revenue moves |
| Unchanged touches | v2 delta | hash excludes `updated_at` |
| 13 malformed records | both payloads | DLQ with specific reasons |
| Invalid update to good row | v2 delta | quarantined, original intact |
| Full replay | run 3 | zero inserts/updates, DLQ deduped |

## Trade-offs taken, plainly

- **Bad records do not advance the watermark.** Their timestamps
  cannot be trusted. Cost: a bad record newer than the watermark is
  re-fetched next run (DLQ dedupe absorbs it). The alternative -
  advancing past it - can permanently skip a record that was only
  temporarily malformed upstream.
- **Validation is strict and first-failure-wins.** Reasons stay
  countable ("how many unknown_status this week?"), at the cost of
  hiding second defects in the same record until the first is fixed.
- **One transaction per run.** All-or-nothing keeps the table, DLQ,
  watermark and run log mutually consistent. Very large batches
  would chunk this, accepting partial progress with per-chunk logs.
- **Stdlib only.** `urllib` + `http.server` + `sqlite3` means the
  pack runs anywhere Python does and every mechanism is visible in
  the code - no `requests`/`tenacity` magic hiding the retry loop.
  In production those libraries are fine; knowing what they do for
  you is the point of this pack.
