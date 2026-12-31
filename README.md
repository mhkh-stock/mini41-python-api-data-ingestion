# Mini #41 - Python API Data Ingestion Pack

**SAMPLE / DEMO data only.** All orders are fictional and served by a
local mock API shipped in this repo (`src/mock_api.py`, stdlib
`http.server`). There is **no real external API dependency** - the
whole pack runs offline and reproducibly, with planted failures
(rate limits, server errors, broken JSON, malformed records,
duplicates, late updates) so every resilience claim is proven by
counters, not asserted. I never claim this as real client work.

**Why I built this pack:** pulling an API once is easy; pulling it
every day without duplicating rows, losing updates, crashing on a 429
or silently loading garbage is the actual job. This pack is that job
in miniature: pagination, retries with backoff, `Retry-After`
handling, incremental loads with a watermark, idempotent upserts, a
dead-letter queue and a run log - each one exercised against a
failure planted on purpose.

## Business question

"Can a small Python pipeline ingest orders from an API that rate-limits,
errors and sends bad records - load 120 orders first, then only the
33-record delta (15 new, 10 late updates, 3 unchanged, 5 bad), then
survive a full replay of that delta without changing a single row?"

## Headline numbers (verified, SAMPLE data)

| Measure | Value |
|---|---|
| Run 1 full load | 133 served = 120 inserted + 5 duplicates skipped + 8 quarantined |
| Run 2 incremental (`since` = watermark) | 33 served = 15 inserted + 10 updated + 3 unchanged + 5 quarantined |
| Run 3 replay of run 2's window | 33 served = 0 inserted + 0 updated + 28 unchanged + 5 quarantined (idempotent) |
| Final table | 135 orders, PKR 1,470,160 total (recomputed independently in checks) |
| Dead-letter queue | 13 rows (8 + 5; replay deduped via `times_seen`, no duplicates) |
| HTTP attempts | 16 total: 10 x 200, 2 x 429, 2 x 500, 1 x 503, 1 x malformed JSON |
| Rate-limit handling | both 429s honoured `Retry-After: 1` (waited the full 1s) |
| Backoff | exponential (0.05s base, doubling, seeded jitter); second 500 wait > first |
| Watermark | 2026-01-10T09:00:00Z after run 1, advanced after run 2, unmoved by replay |
| Invalid update safety | a negative-amount update to ORD-0010 was quarantined; original row untouched |

## How it works

1. **`src/mock_api.py`** - local mock orders API. `GET /orders?limit=&cursor=&since=`
   with cursor pagination; deterministic SAMPLE records; planted
   failures keyed by page (429 on page 2, two 500s on page 3, broken
   JSON on page 4, and again in the incremental scenario).
   `POST /__advance` switches to the delta scenario; `GET /__stats`
   exposes server-side counters.
2. **`src/client.py`** - resilient client (stdlib `urllib`): follows
   `next_cursor` (with a cursor-loop guard), retries 429/5xx/malformed
   JSON/connection errors up to 5 times, honours `Retry-After`
   (capped at 5s so a buggy server cannot stall the pipeline),
   exponential backoff with seeded jitter otherwise. Every attempt is
   logged - that log is the retry proof. Non-retryable 4xx fails fast.
3. **`src/ingest.py`** - validation rules (required fields, date/timestamp
   format, positive numeric amount, known status/region/channel,
   currency), dead-letter quarantine with dedupe, idempotent upsert
   keyed on `order_id` + a content hash of the business fields
   (`updated_at` excluded, so a timestamp-only re-send is "unchanged",
   not an update), watermark = max `updated_at` of valid records,
   run log written in the same transaction as the data.
4. **`sql/schema.sql`** - `orders`, `ingestion_runs` (run log),
   `dead_letter`, `ingestion_state` (watermark).
5. **`src/run_all.py`** - fresh DB, starts the mock, runs full ->
   incremental -> replay, writes `outputs/`.
6. **`src/checks.py`** - independent verification: recomputes counts,
   revenue (from the planted formula), watermark movement, DLQ dedupe
   and HTTP behaviour from the DB + output files.

## How to run

```bash
pip install -r requirements.txt   # only matplotlib (chart); pipeline is stdlib
python3 src/run_all.py            # mock API + 3 runs + outputs
python3 src/checks.py             # independent verification (exit 0 = pass)
```

Optional: run the mock standalone and poke it yourself -
`python3 src/mock_api.py --port 8765`, then
`curl 'http://127.0.0.1:8765/orders?limit=5'`.

## Pointing it at a real API

The client/ingest code does not know the mock exists. To use a real
API: pass its base URL to `OrdersClient`, set `API_TOKEN` in the
environment (sent as `Authorization: Bearer ...`, never hard-code
secrets), and adapt three things to the provider's contract - the
pagination fields (`next_cursor`/`has_more`), the incremental filter
(`since` on `updated_at`, or the provider's equivalent), and the
validation rules in `ingest.validate`. Everything else (retries,
`Retry-After`, upserts, DLQ, watermark, run log) carries over as-is.
Respect the provider's rate limits and terms; the `Retry-After` cap
and max-retries are yours to tune.

## Outputs

`outputs/` holds `summary.json`, `orders_SAMPLE.csv` (final 135 rows),
`dead_letter_SAMPLE.csv` (13 quarantined records with reasons),
`run_log_SAMPLE.csv` + `.txt`, `http_attempts_SAMPLE.csv` (every HTTP
attempt with status and wait - the retry/429 proof) and
`chart_ingestion_runs.png`. The SQLite DB
(`data/api_ingestion_SAMPLE.db`) is rebuildable and not uploaded.
`docs/method.md` explains the design decisions and trade-offs.

## Honest limits

- The mock's failures are scripted and finite; a real API fails in
  unscripted ways (partial pages, schema drift, auth expiry, clock
  skew on `updated_at`). The patterns here are the standard defences,
  not a guarantee.
- Watermark incrementals miss hard deletes upstream and records whose
  `updated_at` does not change when content does; production pipelines
  pair this with periodic full reconciliation.
- Quarantined records never advance the watermark, so a bad record
  newer than the watermark is re-fetched on later incrementals. DLQ
  dedupe (`times_seen`) makes that harmless but not free - the
  alternative (advance past bad records) risks silently skipping a
  record that was only temporarily malformed.
- Single-threaded, one endpoint, no schema-version handling, no
  alerting. It is a teaching pack, not an Airflow replacement.
