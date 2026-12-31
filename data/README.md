# Data - Mini #41 (SAMPLE)

All data is fictional SAMPLE data, generated deterministically by
`src/mock_api.py` and served over HTTP by that same file - there is no
external API and no downloaded dataset. Regenerating (re-running
`src/run_all.py`) reproduces identical records, failures and outputs.
The SQLite database (`api_ingestion_SAMPLE.db`) is rebuilt from
scratch on every run and is not uploaded.

## Planted structure (the pipeline is scored against this)

**Scenario v1 - initial load, 133 records served:**
- 120 valid orders `ORD-0001`..`ORD-0120`
  (amount = `1500 + (i * 137) % 18500` PKR, `updated_at` hourly from
  2026-01-05T10:00Z, so the run-1 watermark lands on
  2026-01-10T09:00:00Z).
- 5 exact duplicates (ORD-0001/0025/0050/0075/0100 re-sent) - must be
  counted unchanged, never double-inserted.
- 8 malformed records, one defect each: missing `order_id`, negative
  amount, non-numeric amount, unknown status, bad `order_date`
  format, empty `customer_id`, wrong currency, unparseable
  `updated_at` - all must land in the dead-letter queue with the
  matching reason.

**Scenario v2 - incremental delta, 33 records served for
`since=<run-1 watermark>`:**
- 15 new orders `ORD-0121`..`ORD-0135`.
- 10 late updates (ORD-0005, 0015, ..., 0095: amount +PKR 1,000,
  status -> delivered, newer `updated_at`) - must update in place.
- 3 unchanged touches (ORD-0002/0003/0004, same content, newer
  `updated_at`) - must count unchanged, proving the content hash
  excludes `updated_at`.
- 5 malformed: zero amount, unknown region, unknown channel, a
  record missing most fields, and an invalid negative-amount update
  to existing ORD-0010 - the original row must survive untouched.

**Transport failures (also planted):** one 429 with `Retry-After: 1`
and two 500s and one malformed-JSON body during the full load; one
429 and one 503 during the incremental. The replay run sees no
failures (the script is consumed), which is itself checked.

Final state after all three runs: 135 orders totalling PKR 1,470,160
(planted formula + 10 x PKR 1,000 updates), 13 dead-letter rows.
