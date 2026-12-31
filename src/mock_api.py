"""Local mock orders API (stdlib http.server only) - SAMPLE data.

Serves deterministic fictional orders so the ingestion pack is fully
reproducible with NO real external API dependency. Planted failures:
one 429 (Retry-After: 1), two 500s, one malformed-JSON payload, plus
malformed records, exact duplicates and late updates in the payloads.

Endpoints:
  GET  /health                  -> {"status": "ok", "scenario": ...}
  GET  /orders?limit=25&cursor=<offset>&since=<ISO timestamp>
                                -> {"data": [...], "next_cursor": ...,
                                    "has_more": bool, "total": int}
  GET  /__stats                 -> server-side request/failure counters
  POST /__advance               -> switch scenario v1 -> v2 (demo control;
                                   a real API would simply have new data)

Run standalone:  python3 src/mock_api.py --port 8765
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

STATUSES = ["paid", "shipped", "delivered", "pending"]
REGIONS = ["Punjab", "Sindh", "KPK", "Balochistan", "ICT"]
CHANNELS = ["web", "mobile", "marketplace"]


def _order(i: int, updated: datetime, amount: float | None = None,
           status: str | None = None) -> dict:
    return {
        "order_id": f"ORD-{i:04d}",
        "customer_id": f"CUST-{((i - 1) % 40) + 1:03d}",
        "order_date": (datetime(2026, 1, 1) + timedelta(days=(i - 1) % 28)).date().isoformat(),
        "status": status or STATUSES[(i - 1) % len(STATUSES)],
        "region": REGIONS[(i - 1) % len(REGIONS)],
        "channel": CHANNELS[(i - 1) % len(CHANNELS)],
        "amount_pkr": amount if amount is not None else float(1500 + (i * 137) % 18500),
        "currency": "PKR",
        "updated_at": updated.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def build_v1() -> list[dict]:
    """Initial load: 120 valid + 5 exact duplicates + 8 malformed = 133."""
    base = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    valid = [_order(i, base + timedelta(hours=i)) for i in range(1, 121)]
    bad = [
        {"customer_id": "CUST-001", "order_date": "2026-01-06", "status": "paid",
         "region": "Punjab", "channel": "web", "amount_pkr": 5000.0,
         "currency": "PKR", "updated_at": "2026-01-06T10:00:00Z"},               # missing order_id
        {**_order(201, base + timedelta(hours=2)), "amount_pkr": -250.0},      # negative amount
        {**_order(202, base + timedelta(hours=3)), "amount_pkr": "lots"},      # amount not numeric
        {**_order(203, base + timedelta(hours=4)), "status": "teleported"},    # unknown status
        {**_order(204, base + timedelta(hours=5)), "order_date": "06/01/2026"},# bad date format
        {**_order(205, base + timedelta(hours=6)), "customer_id": ""},         # empty customer
        {**_order(206, base + timedelta(hours=7)), "currency": "USD"},         # wrong currency
        {**_order(207, base + timedelta(hours=8)), "updated_at": "yesterday"}, # bad updated_at
    ]
    duplicates = [dict(valid[i]) for i in (0, 24, 49, 74, 99)]  # exact re-sends
    records = valid[:60] + bad[:4] + valid[60:] + duplicates + bad[4:]
    assert len(records) == 133
    return records


def build_v2_delta() -> list[dict]:
    """Incremental delta: 15 new + 10 late updates + 3 unchanged touches
    + 5 malformed (incl. 1 invalid update to an existing order) = 33."""
    base = datetime(2026, 2, 1, 9, 0, tzinfo=timezone.utc)
    new = [_order(i, base + timedelta(hours=i - 120)) for i in range(121, 136)]
    updates = []
    for j, i in enumerate(range(5, 100, 10)):  # ORD-0005,0015,...,0095
        orig = _order(i, base)
        updates.append(_order(i, base + timedelta(hours=30 + j),
                              amount=orig["amount_pkr"] + 1000.0, status="delivered"))
    touches = [_order(i, base + timedelta(hours=45 + j))  # same content, newer updated_at
               for j, i in enumerate((2, 3, 4))]
    bad = [
        {**_order(301, base + timedelta(hours=50)), "amount_pkr": 0.0},          # zero amount
        {**_order(302, base + timedelta(hours=51)), "region": "Atlantis"},       # unknown region
        {**_order(303, base + timedelta(hours=52)), "channel": "carrier-pigeon"},# unknown channel
        {"order_id": "ORD-0304", "updated_at": "2026-02-03T12:00:00Z"},          # missing fields
        {**_order(10, base + timedelta(hours=53)), "amount_pkr": -1.0},          # invalid update, must not overwrite ORD-0010
    ]
    records = new + updates + touches + bad
    assert len(records) == 33
    return records


class MockOrdersAPI:
    """Stateful mock: scenario v1, then v2 after advance(). Failure
    injection is keyed by (scenario, cursor, attempt-for-that-cursor)
    so every fresh server replays the identical failure script."""

    # (scenario, cursor) -> list of failures to serve before success
    FAILURES = {
        ("v1", "25"): [(429, {"Retry-After": "1"})],          # rate limited once
        ("v1", "50"): [(500, {}), (500, {})],                 # server error twice
        ("v1", "75"): [("malformed", {})],                    # broken JSON once
        ("v2", "0"): [(429, {"Retry-After": "1"})],           # rate limited again
        ("v2", "25"): [(503, {})],                            # unavailable once
    }

    def __init__(self) -> None:
        self.scenario = "v1"
        self.v1 = build_v1()
        self.v2 = build_v2_delta()
        self.attempts: dict[tuple[str, str], int] = {}
        self.stats = {"requests": 0, "ok_200": 0, "rate_limited_429": 0,
                      "server_error_5xx": 0, "malformed_payload": 0,
                      "pages_served": 0, "records_served": 0}

    def advance(self) -> None:
        self.scenario = "v2"

    def dataset(self, since: str | None) -> list[dict]:
        if self.scenario == "v1":
            rows = self.v1
        else:
            # After advancing, the API holds v1 + delta; `since` filters
            # to the delta window (records with unparseable updated_at
            # are still served - the client must quarantine them).
            rows = self.v1 + self.v2
        if since:
            # Server-side since filter: only parseable timestamps after
            # the watermark are served (an unparseable updated_at can
            # never prove it is newer, so it stays out of incrementals).
            rows = [r for r in rows
                    if isinstance(r.get("updated_at"), str)
                    and len(r["updated_at"]) == 20
                    and r["updated_at"] > since]
        return rows


def make_handler(api: MockOrdersAPI):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # keep test output clean
            pass

        def _send(self, code: int, body: bytes, headers: dict | None = None):
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            if urlparse(self.path).path == "/__advance":
                api.advance()
                self._send(200, json.dumps({"scenario": api.scenario}).encode())
            else:
                self._send(404, b'{"error": "not found"}')

        def do_GET(self):
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            if parsed.path == "/health":
                return self._send(200, json.dumps(
                    {"status": "ok", "scenario": api.scenario}).encode())
            if parsed.path == "/__stats":
                return self._send(200, json.dumps(api.stats).encode())
            if parsed.path != "/orders":
                return self._send(404, b'{"error": "not found"}')

            api.stats["requests"] += 1
            limit = max(1, min(100, int(qs.get("limit", ["25"])[0])))
            cursor = qs.get("cursor", ["0"])[0]
            since = qs.get("since", [None])[0]
            key = (api.scenario, cursor)
            attempt = api.attempts.get(key, 0)
            api.attempts[key] = attempt + 1
            failures = MockOrdersAPI.FAILURES.get(key, [])
            if attempt < len(failures):
                kind, headers = failures[attempt]
                if kind == "malformed":
                    api.stats["malformed_payload"] += 1
                    return self._send(200, b'{"data": [ {broken json,,,')
                if kind == 429:
                    api.stats["rate_limited_429"] += 1
                else:
                    api.stats["server_error_5xx"] += 1
                return self._send(kind, json.dumps(
                    {"error": f"planted {kind}"}).encode(), headers)

            rows = api.dataset(since)
            offset = int(cursor)
            page = rows[offset:offset + limit]
            has_more = offset + limit < len(rows)
            api.stats["ok_200"] += 1
            api.stats["pages_served"] += 1
            api.stats["records_served"] += len(page)
            self._send(200, json.dumps({
                "data": page,
                "next_cursor": str(offset + limit) if has_more else None,
                "has_more": has_more,
                "total": len(rows),
            }).encode())

    return Handler


def serve(port: int = 0) -> tuple[ThreadingHTTPServer, MockOrdersAPI, str]:
    api = MockOrdersAPI()
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(api))
    return server, api, f"http://127.0.0.1:{server.server_address[1]}"


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Mock orders API (SAMPLE data)")
    ap.add_argument("--port", type=int, default=8765)
    args = ap.parse_args()
    srv, _api, url = serve(args.port)
    print(f"Mock orders API (SAMPLE) at {url}  -  GET /orders?limit=25")
    print("POST /__advance switches to the incremental (v2) scenario.")
    srv.serve_forever()
