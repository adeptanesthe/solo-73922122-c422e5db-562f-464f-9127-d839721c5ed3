#!/usr/bin/env python3
"""Synthetic end-to-end request script.

Runs against a live server (default http://127.0.0.1:8000) and walks through
the whole lifecycle, asserting each result:

  1. gap in trade stream numbers: report 1, 3, 2 and watch 3 drain after 2,
  2. settlement receipt in integer cents,
  3. a correction trial that stays open while a settlement lands, then is
     returned at commit with the posted result preserved,
  4. an admissible correction that is committed.

Standard library only, so it runs on the host or inside the container:

    python examples/demo.py --base-url http://127.0.0.1:8000
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
import uuid


class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def call(self, method: str, path: str, body: dict | None = None, expect: int = 200):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            self.base + path,
            data=data,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                status, payload = resp.status, json.loads(resp.read() or b"null")
        except urllib.error.HTTPError as exc:
            status, payload = exc.code, json.loads(exc.read() or b"null")
        if status != expect:
            raise AssertionError(
                f"{method} {path} -> {status}, expected {expect}: {json.dumps(payload)}"
            )
        return payload

    def post(self, path: str, body=None, expect: int = 200):
        return self.call("POST", path, body, expect)

    def get(self, path: str):
        return self.call("GET", path, expect=200)


def check(label: str, condition: bool, detail="") -> None:
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {label}" + (f"  ({detail})" if detail else ""))
    if not condition:
        raise AssertionError(label)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    args = parser.parse_args()

    c = Client(args.base_url)
    run = uuid.uuid4().hex[:8]
    s_gap = f"DEMO-GAP-{run}"
    s_corr = f"DEMO-CORR-{run}"

    print(f"health: {c.get('/healthz')}")

    # ------------------------------------------------------------------
    print("\n[1] gap fill and settlement")
    c.post("/sessions", {"session": s_gap, "constituent_code": "600000"}, expect=201)
    c.post(
        f"/sessions/{s_gap}/subscriptions",
        {"order_no": "ORD-1", "substitute_qty": 1000, "prepaid_cents": 12_000_000},
        expect=201,
    )
    first = c.post(
        f"/sessions/{s_gap}/trades", {"stream_no": 1, "qty": 600, "price_cents": 11_750},
        expect=201,
    )
    check("stream 1 accepted", first["status"] == "accepted")
    held = c.post(
        f"/sessions/{s_gap}/trades", {"stream_no": 3, "qty": 300, "price_cents": 11_800},
        expect=201,
    )
    check("stream 3 held behind the gap", held["status"] == "queued")
    check(
        "held stream 3 allocates nothing yet",
        c.get(f"/sessions/{s_gap}/subscriptions/ORD-1")["allocated_qty"] == 600,
    )
    c.post(
        f"/sessions/{s_gap}/trades", {"stream_no": 2, "qty": 400, "price_cents": 11_780},
        expect=201,
    )
    order = c.get(f"/sessions/{s_gap}/subscriptions/ORD-1")
    check("gap fill completes the order", order["allocated_qty"] == 1000, str(order["allocated_qty"]))
    check(
        "shares arrive in stream order",
        [a["stream_no"] for a in order["allocations"]] == [1, 2],
        str([a["stream_no"] for a in order["allocations"]]),
    )
    expected_cost = 600 * 11_750 + 400 * 11_780
    check("cost is integer cents", order["cost_cents"] == expected_cost, f"{order['cost_cents']}")
    receipt = c.post(f"/sessions/{s_gap}/subscriptions/ORD-1/settle")
    check(
        "receipt difference = prepaid - cost",
        receipt["difference_cents"] == 12_000_000 - expected_cost,
        f"{receipt['difference_cents']}",
    )
    check("re-sent settlement returns the original receipt",
          c.post(f"/sessions/{s_gap}/subscriptions/ORD-1/settle") == receipt)

    # ------------------------------------------------------------------
    print("\n[2] correction trial, settlement during trial, commit returned")
    c.post("/sessions", {"session": s_corr, "constituent_code": "000001"}, expect=201)
    c.post(
        f"/sessions/{s_corr}/subscriptions",
        {"order_no": "A", "substitute_qty": 100, "prepaid_cents": 1_100_000},
        expect=201,
    )
    c.post(
        f"/sessions/{s_corr}/subscriptions",
        {"order_no": "B", "substitute_qty": 100, "prepaid_cents": 1_100_000},
        expect=201,
    )
    c.post(f"/sessions/{s_corr}/trades", {"stream_no": 1, "qty": 100, "price_cents": 10_000}, expect=201)
    c.post(f"/sessions/{s_corr}/trades", {"stream_no": 2, "qty": 100, "price_cents": 10_000}, expect=201)

    trial = c.post(
        f"/sessions/{s_corr}/trades/2/corrections",
        {"qty": 100, "price_cents": 10_500},
        expect=201,
    )
    check("trial opened on trade 2", trial["status"] == "trial")
    cid = trial["correction_id"]
    b_before = c.get(f"/sessions/{s_corr}/subscriptions/B")
    check("trial does not move the books", b_before["cost_cents"] == 1_000_000)
    # a settlement lands while the trial is open
    receipt_b = c.post(f"/sessions/{s_corr}/subscriptions/B/settle")
    check("settlement during trial succeeds", receipt_b["status"] == "settled")
    commit = c.post(f"/sessions/{s_corr}/corrections/{cid}/commit", expect=409)
    detail = commit.get("details", {})
    check(
        "commit returned because a settled cost would change",
        commit["error"] == "correction_rejected",
        detail.get("reason", commit.get("message", "")),
    )
    b_after = c.get(f"/sessions/{s_corr}/subscriptions/B")
    check(
        "posted result preserved",
        b_after["cost_cents"] == b_before["cost_cents"]
        and c.get(f"/sessions/{s_corr}/subscriptions/B/receipt") == receipt_b,
    )

    # ------------------------------------------------------------------
    print("\n[3] operable correction committed")
    s_ok = f"DEMO-OK-{run}"
    c.post("/sessions", {"session": s_ok, "constituent_code": "300750"}, expect=201)
    c.post(
        f"/sessions/{s_ok}/subscriptions",
        {"order_no": "A", "substitute_qty": 100, "prepaid_cents": 0},
        expect=201,
    )
    c.post(f"/sessions/{s_ok}/trades", {"stream_no": 1, "qty": 60, "price_cents": 10_000}, expect=201)
    trial = c.post(
        f"/sessions/{s_ok}/trades/1/corrections",
        {"qty": 45, "price_cents": 10_000},
        expect=201,
    )
    done = c.post(f"/sessions/{s_ok}/corrections/{trial['correction_id']}/commit")
    check("correction applied", done["status"] == "applied")
    a = c.get(f"/sessions/{s_ok}/subscriptions/A")
    check("quantity corrected on the open order", a["allocated_qty"] == 45, str(a["allocated_qty"]))
    check("cost follows the correction", a["cost_cents"] == 45 * 10_000)

    print("\nAll synthetic checks passed.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
