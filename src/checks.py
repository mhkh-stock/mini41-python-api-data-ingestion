"""Independent verification for Mini #41 (SAMPLE data).

Recomputes every headline from the SQLite DB and the output files -
nothing is taken on trust from run_all's own summary. Expected values
are derived from the planted mock design by separate arithmetic.
Exit 0 = all checks pass. Usage: python3 src/checks.py
"""
from __future__ import annotations

import csv
import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "outputs"
passed, failed = [], []


def check(name: str, condition: bool, detail: str = ""):
    (passed if condition else failed).append(name)
    print(f"{'PASS' if condition else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))


def read_csv(name):
    with (OUT / name).open(newline="") as f:
        return list(csv.DictReader(f))


def main() -> int:
    summary = json.loads((OUT / "summary.json").read_text())
    conn = sqlite3.connect(ROOT / "data" / "api_ingestion_SAMPLE.db")
    conn.row_factory = sqlite3.Row
    orders = [dict(r) for r in conn.execute("SELECT * FROM orders ORDER BY order_id")]
    runs = [dict(r) for r in conn.execute("SELECT * FROM ingestion_runs ORDER BY run_id")]
    dlq = [dict(r) for r in conn.execute("SELECT * FROM dead_letter ORDER BY dlq_id")]
    watermark = conn.execute(
        "SELECT value FROM ingestion_state WHERE key='watermark'").fetchone()["value"]
    conn.close()
    orders_csv = read_csv("orders_SAMPLE.csv")
    attempts = read_csv("http_attempts_SAMPLE.csv")
    run_log_csv = read_csv("run_log_SAMPLE.csv")

    # --- run outcomes reconcile -------------------------------------------
    expected_runs = [  # (served, inserted, updated, unchanged, quarantined)
        (133, 120, 0, 5, 8),    # full: 120 valid + 5 duplicates + 8 bad
        (33, 15, 10, 3, 5),     # incremental: 15 new + 10 updates + 3 touches + 5 bad
        (33, 0, 0, 28, 5),      # replay: idempotent, nothing inserted/updated
    ]
    check("three runs logged", len(runs) == 3, f"runs={len(runs)}")
    for i, (run, exp) in enumerate(zip(runs, expected_runs), 1):
        got = (run["records_served"], run["inserted"], run["updated"],
               run["unchanged"], run["quarantined"])
        check(f"run {i} outcome counts", got == exp, f"got={got} expected={exp}")
        check(f"run {i} counts sum to served",
              run["inserted"] + run["updated"] + run["unchanged"]
              + run["quarantined"] == run["records_served"])
    check("run log CSV matches DB run log", len(run_log_csv) == 3 and all(
        int(c["records_served"]) == r["records_served"]
        for c, r in zip(run_log_csv, runs)))
    check("summary runs match DB", all(
        s["inserted"] == r["inserted"] and s["quarantined"] == r["quarantined"]
        for s, r in zip(summary["runs"], runs)))

    # --- final state, recomputed from the planted formula -----------------
    def planted_amount(i):  # mock design: 1500 + (i*137) % 18500
        return float(1500 + (i * 137) % 18500)

    expected_revenue = sum(planted_amount(i) for i in range(1, 136)) + 10 * 1000.0
    db_revenue = round(sum(o["amount_pkr"] for o in orders), 2)
    csv_revenue = round(sum(float(o["amount_pkr"]) for o in orders_csv), 2)
    check("final order count 135", len(orders) == 135, f"orders={len(orders)}")
    check("no duplicate order_ids", len({o['order_id'] for o in orders}) == 135)
    check("revenue recomputed from planted formula",
          db_revenue == expected_revenue, f"db={db_revenue} expected={expected_revenue}")
    check("orders CSV revenue matches DB", csv_revenue == db_revenue)
    check("orders CSV rows match DB", len(orders_csv) == len(orders))
    check("summary final_orders/revenue match DB",
          summary["final_orders"] == 135
          and summary["final_revenue_pkr"] == db_revenue)
    by_id = {o["order_id"]: o for o in orders}
    check("late update applied (ORD-0005 +1000, delivered)",
          by_id["ORD-0005"]["amount_pkr"] == planted_amount(5) + 1000
          and by_id["ORD-0005"]["status"] == "delivered")
    check("invalid update did NOT overwrite ORD-0010",
          by_id["ORD-0010"]["amount_pkr"] == planted_amount(10))
    check("all amounts positive, currency PKR",
          all(o["amount_pkr"] > 0 and o["currency"] == "PKR" for o in orders))
    check("new orders first seen in run 2",
          all(by_id[f"ORD-{i:04d}"]["first_seen_run"] == 2 for i in range(121, 136)))

    # --- watermark / incremental ------------------------------------------
    check("watermark after run 1", runs[0]["new_watermark"] == "2026-01-10T09:00:00Z",
          runs[0]["new_watermark"])
    check("run 2 used run 1 watermark as since",
          runs[1]["since_watermark"] == runs[0]["new_watermark"])
    check("watermark advanced after run 2 and persisted",
          watermark == runs[1]["new_watermark"] > runs[0]["new_watermark"],
          watermark)
    check("replay did not move the watermark",
          runs[2]["new_watermark"] == runs[1]["new_watermark"])

    # --- dead letter --------------------------------------------------------
    check("dead-letter rows 13 (8 + 5, replay deduped)", len(dlq) == 13,
          f"dlq={len(dlq)}")
    check("replayed bad records bumped times_seen to 2",
          sum(1 for d in dlq if d["times_seen"] == 2) == 5
          and sum(1 for d in dlq if d["times_seen"] == 1) == 8)
    reasons = {d["reason"] for d in dlq}
    check("quarantine reasons cover planted defects",
          {"missing_order_id", "amount_not_positive", "amount_not_numeric",
           "unknown_status", "bad_order_date", "missing_customer_id",
           "unexpected_currency", "bad_updated_at", "unknown_region",
           "unknown_channel"} <= reasons, f"reasons={sorted(reasons)}")
    check("summary DLQ count/reasons match DB",
          summary["dead_letter_rows"] == 13
          and sum(summary["dead_letter_reasons"].values()) == 13)

    # --- HTTP behaviour proven by the attempt log ---------------------------
    by_status = {}
    for a in attempts:
        by_status[a["status"]] = by_status.get(a["status"], 0) + 1
    check("attempts by status (200/429/500/503/malformed)",
          by_status == {"200": 10, "429": 2, "500": 2, "503": 1,
                        "malformed_json": 1}, f"got={by_status}")
    check("summary attempts match attempt log",
          summary["http_attempts_by_status"] ==
          {"200": 10, "429": 2, "500": 2, "503": 1, "malformed_json": 1})
    check("server-side counters agree (429=2, 5xx=3, malformed=1)",
          summary["server_stats"]["rate_limited_429"] == 2
          and summary["server_stats"]["server_error_5xx"] == 3
          and summary["server_stats"]["malformed_payload"] == 1)
    waits_429 = [float(a["wait_s"]) for a in attempts if a["status"] == "429"]
    check("Retry-After honoured (waited the full 1s, twice)",
          waits_429 == [1.0, 1.0], f"waits={waits_429}")
    waits_500 = [float(a["wait_s"]) for a in attempts
                 if a["status"] == "500" and a["run_label"].startswith("Run 1")]
    check("exponential backoff grows between 500 retries",
          len(waits_500) == 2 and waits_500[1] > waits_500[0] > 0,
          f"waits={waits_500}")
    check("every run's attempts = pages + retries",
          all(r["http_attempts"] - r["retries"] in (2, 6) for r in runs),
          str([(r["http_attempts"], r["retries"]) for r in runs]))
    check("pagination: run 1 fetched 6 pages of 25 for 133 records",
          sum(1 for a in attempts if a["run_label"].startswith("Run 1")
              and a["status"] == "200") == 6)

    # --- artefacts ----------------------------------------------------------
    readme = (ROOT / "README.md").read_text()
    check("README labelled SAMPLE and carries headline numbers",
          "SAMPLE" in readme and "135" in readme and "133" in readme)
    check("LICENSE present, 270 bytes (canonical proprietary text)",
          (ROOT / "LICENSE").stat().st_size == 270)
    check("chart PNG exists and is non-trivial",
          (OUT / "chart_ingestion_runs.png").stat().st_size > 10_000)
    check("run log txt has one line per run",
          (OUT / "run_log_SAMPLE.txt").read_text().count("run ") >= 3)
    check("summary labelled sample_data", summary["sample_data"] is True)

    print(f"\n{len(passed)} passed, {len(failed)} failed")
    if failed:
        print("FAILED:", ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
