"""Ingestion engine: validate -> quarantine bad records -> idempotent
upsert into SQLite -> advance watermark -> write the run log.

Idempotency key: order_id (primary key) + content_hash of the business
fields (updated_at excluded, so a re-send that only touches the
timestamp counts as unchanged, not as an update). Replaying the same
window therefore inserts/updates nothing - proven by run 3 in run_all.
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STATUSES = {"pending", "paid", "shipped", "delivered", "cancelled"}
REGIONS = {"Punjab", "Sindh", "KPK", "Balochistan", "ICT"}
CHANNELS = {"web", "mobile", "marketplace"}
BUSINESS_FIELDS = ["order_id", "customer_id", "order_date", "status",
                   "region", "channel", "amount_pkr", "currency"]
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def validate(rec: dict) -> str | None:
    """Return a quarantine reason, or None if the record is loadable.
    First failing rule wins, so reasons stay specific and countable."""
    if not isinstance(rec, dict):
        return "not_an_object"
    for field in BUSINESS_FIELDS + ["updated_at"]:
        if field not in rec or rec[field] in (None, ""):
            return f"missing_{field}"
    if not DATE_RE.match(str(rec["order_date"])):
        return "bad_order_date"
    try:
        datetime.strptime(rec["order_date"], "%Y-%m-%d")
    except ValueError:
        return "bad_order_date"
    if not TS_RE.match(str(rec["updated_at"])):
        return "bad_updated_at"
    if not isinstance(rec["amount_pkr"], (int, float)) or isinstance(rec["amount_pkr"], bool):
        return "amount_not_numeric"
    if rec["amount_pkr"] <= 0:
        return "amount_not_positive"
    if rec["status"] not in STATUSES:
        return "unknown_status"
    if rec["region"] not in REGIONS:
        return "unknown_region"
    if rec["channel"] not in CHANNELS:
        return "unknown_channel"
    if rec["currency"] != "PKR":
        return "unexpected_currency"
    return None


def content_hash(rec: dict) -> str:
    canonical = json.dumps({f: rec[f] for f in BUSINESS_FIELDS},
                           sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def payload_hash(rec: dict) -> str:
    canonical = json.dumps(rec, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


class Ingestor:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        schema = (ROOT / "sql" / "schema.sql").read_text()
        self.conn.executescript(schema)
        self.conn.commit()

    def watermark(self) -> str | None:
        row = self.conn.execute(
            "SELECT value FROM ingestion_state WHERE key='watermark'").fetchone()
        return row["value"] if row else None

    def run(self, records: list[dict], run_label: str, mode: str,
            since: str | None, http_attempts: int, retries: int) -> dict:
        """Load one fetched batch in a single transaction. The run-log
        row is written in the same transaction as the data, so the log
        can never claim a load that did not commit."""
        cur = self.conn.cursor()
        cur.execute(
            "INSERT INTO ingestion_runs (run_label, mode, since_watermark,"
            " records_served, inserted, updated, unchanged, quarantined,"
            " http_attempts, retries) VALUES (?,?,?,?,0,0,0,0,?,?)",
            (run_label, mode, since, len(records), http_attempts, retries))
        run_id = cur.lastrowid
        counts = {"inserted": 0, "updated": 0, "unchanged": 0, "quarantined": 0}
        max_valid_updated = since

        for rec in records:
            reason = validate(rec)
            if reason:
                counts["quarantined"] += 1
                # Dead-letter dedupe: replaying the same bad record bumps
                # times_seen instead of piling up duplicate DLQ rows.
                cur.execute(
                    "INSERT INTO dead_letter (order_id, reason, payload_json,"
                    " payload_hash, first_seen_run) VALUES (?,?,?,?,?)"
                    " ON CONFLICT(payload_hash, reason)"
                    " DO UPDATE SET times_seen = times_seen + 1",
                    (rec.get("order_id") if isinstance(rec, dict) else None,
                     reason, json.dumps(rec, sort_keys=True, default=str),
                     payload_hash(rec), run_id))
                continue

            h = content_hash(rec)
            existing = cur.execute(
                "SELECT content_hash FROM orders WHERE order_id=?",
                (rec["order_id"],)).fetchone()
            if existing is None:
                cur.execute(
                    "INSERT INTO orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (rec["order_id"], rec["customer_id"], rec["order_date"],
                     rec["status"], rec["region"], rec["channel"],
                     float(rec["amount_pkr"]), rec["currency"], rec["updated_at"],
                     h, run_id, run_id))
                counts["inserted"] += 1
            elif existing["content_hash"] != h:
                cur.execute(
                    "UPDATE orders SET customer_id=?, order_date=?, status=?,"
                    " region=?, channel=?, amount_pkr=?, currency=?,"
                    " updated_at=?, content_hash=?, last_seen_run=?"
                    " WHERE order_id=?",
                    (rec["customer_id"], rec["order_date"], rec["status"],
                     rec["region"], rec["channel"], float(rec["amount_pkr"]),
                     rec["currency"], rec["updated_at"], h, run_id,
                     rec["order_id"]))
                counts["updated"] += 1
            else:
                cur.execute("UPDATE orders SET last_seen_run=? WHERE order_id=?",
                            (run_id, rec["order_id"]))
                counts["unchanged"] += 1
            if max_valid_updated is None or rec["updated_at"] > max_valid_updated:
                max_valid_updated = rec["updated_at"]

        # Watermark = max updated_at of VALID records only. A quarantined
        # record never advances it (its timestamp cannot be trusted);
        # DLQ dedupe makes the resulting re-fetch harmless.
        new_watermark = max_valid_updated
        if mode != "replay" and new_watermark:
            cur.execute(
                "INSERT INTO ingestion_state (key, value) VALUES ('watermark',?)"
                " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (new_watermark,))
        cur.execute(
            "UPDATE ingestion_runs SET inserted=?, updated=?, unchanged=?,"
            " quarantined=?, new_watermark=? WHERE run_id=?",
            (counts["inserted"], counts["updated"], counts["unchanged"],
             counts["quarantined"], new_watermark, run_id))
        self.conn.commit()
        return {"run_id": run_id, "run_label": run_label, "mode": mode,
                "since_watermark": since, "new_watermark": new_watermark,
                "records_served": len(records), **counts,
                "http_attempts": http_attempts, "retries": retries}

    def close(self):
        self.conn.close()
