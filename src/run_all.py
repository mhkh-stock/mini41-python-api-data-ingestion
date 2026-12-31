"""End-to-end demo (SAMPLE data, local mock API only):

  Run 1  full load        - 133 served (120 valid, 5 duplicates, 8 bad),
                            surviving a 429, two 500s and broken JSON
  Run 2  incremental      - since=watermark, 33 served (15 new,
                            10 late updates, 3 unchanged, 5 bad)
  Run 3  replay           - same window as run 2 again; must insert and
                            update NOTHING (idempotency proof)

Writes outputs/ (summary.json, CSVs, chart, run log) and the SQLite DB
(data/api_ingestion_SAMPLE.db, rebuildable, not uploaded).
Usage: python3 src/run_all.py
"""
from __future__ import annotations

import csv
import json
import sqlite3
import sys
import threading
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from client import OrdersClient          # noqa: E402
from ingest import Ingestor              # noqa: E402
from mock_api import serve               # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "data" / "api_ingestion_SAMPLE.db"
OUT = ROOT / "outputs"


def do_run(ingestor, base_url, label, mode, since, seed):
    client = OrdersClient(base_url, page_size=25, seed=seed)
    records = client.fetch_all(since=since)
    retries = sum(1 for a in client.attempt_log if a["note"] != "ok")
    result = ingestor.run(records, label, mode, since,
                          http_attempts=len(client.attempt_log), retries=retries)
    attempts = [{"run_label": label, **a} for a in client.attempt_log]
    print(f"{label}: served={result['records_served']} "
          f"inserted={result['inserted']} updated={result['updated']} "
          f"unchanged={result['unchanged']} quarantined={result['quarantined']} "
          f"attempts={result['http_attempts']} retries={retries} "
          f"watermark={result['new_watermark']}")
    return result, attempts


def write_csv(path: Path, rows: list[dict], fields: list[str]):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows({k: r.get(k) for k in fields} for r in rows)


def chart(runs, attempts):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    labels = [r["run_label"].split(" - ")[0] for r in runs]
    bottom = [0] * len(runs)
    for key, colour in [("inserted", "#2e7d32"), ("updated", "#1565c0"),
                        ("unchanged", "#9e9e9e"), ("quarantined", "#c62828")]:
        vals = [r[key] for r in runs]
        axes[0].bar(labels, vals, bottom=bottom, label=key, color=colour)
        bottom = [b + v for b, v in zip(bottom, vals)]
    axes[0].set_title("Records by outcome per run (SAMPLE)")
    axes[0].set_ylabel("records")
    axes[0].legend(fontsize=8)

    by_status = Counter(str(a["status"]) for a in attempts)
    order = ["200", "429", "500", "503", "malformed_json"]
    vals = [by_status.get(k, 0) for k in order]
    axes[1].bar(order, vals, color=["#2e7d32", "#ef6c00", "#c62828",
                                    "#c62828", "#6a1b9a"])
    axes[1].set_title("HTTP attempts by status (retries proven)")
    axes[1].set_ylabel("attempts")
    for i, v in enumerate(vals):
        axes[1].text(i, v + 0.15, str(v), ha="center", fontsize=9)
    fig.tight_layout()
    fig.savefig(OUT / "chart_ingestion_runs.png", dpi=150)
    plt.close(fig)


def main() -> int:
    OUT.mkdir(exist_ok=True)
    DB.unlink(missing_ok=True)
    server, api, base_url = serve(port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    ingestor = Ingestor(DB)
    all_attempts, runs = [], []
    try:
        r1, a1 = do_run(ingestor, base_url, "Run 1 - full load", "full", None, seed=41)
        watermark_1 = ingestor.watermark()
        api.advance()  # new data appears upstream (demo control endpoint)
        r2, a2 = do_run(ingestor, base_url, "Run 2 - incremental", "incremental",
                        watermark_1, seed=42)
        r3, a3 = do_run(ingestor, base_url, "Run 3 - replay (idempotency)",
                        "replay", watermark_1, seed=43)
        runs, all_attempts = [r1, r2, r3], a1 + a2 + a3
    finally:
        ingestor.close()
        server.shutdown()

    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row
    orders = [dict(r) for r in conn.execute(
        "SELECT order_id, customer_id, order_date, status, region, channel,"
        " amount_pkr, currency, updated_at, first_seen_run, last_seen_run"
        " FROM orders ORDER BY order_id")]
    dlq = [dict(r) for r in conn.execute(
        "SELECT dlq_id, order_id, reason, first_seen_run, times_seen, payload_json"
        " FROM dead_letter ORDER BY dlq_id")]
    run_rows = [dict(r) for r in conn.execute(
        "SELECT * FROM ingestion_runs ORDER BY run_id")]
    conn.close()

    write_csv(OUT / "orders_SAMPLE.csv", orders, list(orders[0].keys()))
    write_csv(OUT / "dead_letter_SAMPLE.csv", dlq, list(dlq[0].keys()))
    write_csv(OUT / "run_log_SAMPLE.csv", run_rows, list(run_rows[0].keys()))
    write_csv(OUT / "http_attempts_SAMPLE.csv", all_attempts,
              ["run_label", "cursor", "attempt", "status", "wait_s", "note"])
    chart(runs, all_attempts)

    by_status = Counter(str(a["status"]) for a in all_attempts)
    summary = {
        "sample_data": True,
        "source": "local mock API (src/mock_api.py), no external API",
        "runs": [{k: r[k] for k in ("run_label", "mode", "since_watermark",
                                    "new_watermark", "records_served", "inserted",
                                    "updated", "unchanged", "quarantined",
                                    "http_attempts", "retries")} for r in runs],
        "final_orders": len(orders),
        "final_revenue_pkr": round(sum(o["amount_pkr"] for o in orders), 2),
        "dead_letter_rows": len(dlq),
        "dead_letter_reasons": dict(sorted(Counter(d["reason"] for d in dlq).items())),
        "http_attempts_by_status": {k: by_status.get(k, 0) for k in
                                    ("200", "429", "500", "503", "malformed_json")},
        "retry_after_waits_s": [a["wait_s"] for a in all_attempts
                                if a["status"] == 429],
        "server_stats": api.stats,
        "watermark_after_run1": runs[0]["new_watermark"],
        "final_watermark": runs[1]["new_watermark"],
    }
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    log_lines = ["Mini #41 run log (SAMPLE) - one line per ingestion run",
                 "=" * 72]
    for r in run_rows:
        log_lines.append(
            f"run {r['run_id']} [{r['mode']}] {r['run_label']}: "
            f"served={r['records_served']} inserted={r['inserted']} "
            f"updated={r['updated']} unchanged={r['unchanged']} "
            f"quarantined={r['quarantined']} attempts={r['http_attempts']} "
            f"retries={r['retries']} since={r['since_watermark']} "
            f"watermark={r['new_watermark']} status={r['status']}")
    (OUT / "run_log_SAMPLE.txt").write_text("\n".join(log_lines) + "\n")
    print(f"final orders={len(orders)} revenue_pkr={summary['final_revenue_pkr']} "
          f"dead_letter={len(dlq)} attempts={dict(by_status)}")
    print("outputs written to outputs/ ; now run: python3 src/checks.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
