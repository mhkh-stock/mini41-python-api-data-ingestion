# Documentation - Mini #41 Python API Data Ingestion Pack

SAMPLE data only (local mock API, no external dependency). This file is
the file-by-file reference; `docs/method.md` covers the design
decisions, `README.md` the headlines.

## Layout

```
README.md            headlines, how to run, real-API notes, honest limits
DOCUMENTATION.md     this file
LICENSE              proprietary, all rights reserved
requirements.txt     matplotlib only (chart); pipeline is stdlib
data/README.md       what the SAMPLE data is and how it is planted
data/api_ingestion_SAMPLE.db   rebuildable SQLite output (not uploaded)
sql/schema.sql       orders / ingestion_runs / dead_letter / ingestion_state
src/mock_api.py      local mock orders API with planted failures
src/client.py        pagination + retries + backoff + Retry-After
src/ingest.py        validation, DLQ, idempotent upsert, watermark, run log
src/run_all.py       full -> incremental -> replay, writes outputs/
src/checks.py        independent verification (exit 0 = pass)
docs/method.md       method, trade-offs, failure catalogue
outputs/             summary.json, CSVs, run log, chart PNG
```

## Mock API contract (`src/mock_api.py`)

- `GET /orders?limit=25&cursor=<offset>&since=<ISO-8601 UTC>` returns
  `{"data": [...], "next_cursor": str|null, "has_more": bool, "total": int}`.
- `GET /health`, `GET /__stats` (server-side counters),
  `POST /__advance` (demo control: switch to the delta scenario; a
  real API simply has new data).
- Failure script (deterministic, keyed by scenario + cursor):
  v1 page at cursor 25 -> one `429` with `Retry-After: 1`;
  cursor 50 -> two `500`s; cursor 75 -> one malformed-JSON body.
  v2 cursor 0 -> one `429`; cursor 25 -> one `503`.
- Payload defects: see `data/README.md` (8 bad + 5 duplicates in v1;
  5 bad incl. an invalid update, 10 late updates, 3 unchanged touches
  in the v2 delta).

## Client (`src/client.py`)

`OrdersClient(base_url, page_size=25, max_retries=5, backoff_base=0.05,
retry_after_cap=5.0, timeout=10, seed=41, token=None)`.
Token defaults to the `API_TOKEN` environment variable.
`fetch_all(since=None)` follows cursors until `has_more` is false and
raises on a cursor loop, a missing `next_cursor`, a non-retryable
HTTP status, or exhausted retries. Retryable: 429, 500, 502, 503, 504,
malformed JSON, connection errors. Waits: `Retry-After` seconds for
429 (capped), otherwise `base * 2^attempt + jitter[0, base)` with a
seeded RNG so waits are reproducible. `attempt_log` records every
attempt (cursor, attempt number, status, wait, note).

## Ingest (`src/ingest.py`)

- `validate(rec)` returns the first failing rule as a reason string
  (`missing_<field>`, `bad_order_date`, `bad_updated_at`,
  `amount_not_numeric`, `amount_not_positive`, `unknown_status`,
  `unknown_region`, `unknown_channel`, `unexpected_currency`) or None.
- `content_hash(rec)` = SHA-256 of the canonical JSON of the business
  fields (excludes `updated_at`).
- `Ingestor.run(records, label, mode, since, http_attempts, retries)`
  loads one batch in a single transaction: insert / update /
  unchanged by `order_id` + hash, quarantine to `dead_letter`
  (deduplicated on payload hash + reason, `times_seen` incremented),
  watermark advanced to the max valid `updated_at` (never on replay),
  run-log row committed with the data.

## Outputs

| File | Contents |
|---|---|
| `outputs/summary.json` | per-run counts, final totals, DLQ reasons, HTTP attempts by status, server stats, watermarks |
| `outputs/orders_SAMPLE.csv` | final 135 orders |
| `outputs/dead_letter_SAMPLE.csv` | 13 quarantined records, reason, times_seen, raw payload |
| `outputs/run_log_SAMPLE.csv` / `.txt` | one row/line per run |
| `outputs/http_attempts_SAMPLE.csv` | every HTTP attempt: run, cursor, attempt, status, wait, note |
| `outputs/chart_ingestion_runs.png` | outcomes per run + attempts by status |

## Verification

`python3 src/checks.py` recomputes everything from the DB and output
files (counts per run, revenue from the planted amount formula,
watermark movement, DLQ dedupe, 429 waits, backoff growth, server
counters, README/LICENSE/artefact sanity) and exits non-zero on any
failure. Running `run_all.py` twice reproduces identical
`summary.json` (seeded jitter, no wall-clock values in the summary).
