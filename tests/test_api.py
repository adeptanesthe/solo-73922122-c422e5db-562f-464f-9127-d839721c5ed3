"""End-to-end tests against the HTTP API (in-process TestClient)."""

from __future__ import annotations

import sqlite3
import warnings

import pytest

warnings.filterwarnings("ignore", category=DeprecationWarning)

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402


@pytest.fixture()
def client(tmp_path, monkeypatch):
    path = str(tmp_path / "test.db")
    monkeypatch.setattr("app.main.DB_PATH", path)
    with TestClient(app) as c:
        c.db_path = path
        yield c


def mk_session(c, session="S", code="600000"):
    r = c.post("/sessions", json={"session": session, "constituent_code": code})
    assert r.status_code in (200, 201), r.text
    return r.json()


def sub(c, order_no, qty, prepaid, session="S"):
    return c.post(
        f"/sessions/{session}/subscriptions",
        json={"order_no": order_no, "substitute_qty": qty, "prepaid_cents": prepaid},
    )


def trade(c, stream_no, qty, price, session="S"):
    return c.post(
        f"/sessions/{session}/trades",
        json={"stream_no": stream_no, "qty": qty, "price_cents": price},
    )


def order(c, order_no, session="S"):
    return c.get(f"/sessions/{session}/subscriptions/{order_no}")


def settle(c, order_no, session="S"):
    return c.post(f"/sessions/{session}/subscriptions/{order_no}/settle")


# ---------------------------------------------------------------------------
# basic bookkeeping


def test_session_is_one_constituent_and_idempotent(client):
    mk_session(client, "S", "600000")
    again = mk_session(client, "S", "600000")
    assert again["status"] == "existing"
    clash = client.post("/sessions", json={"session": "S", "constituent_code": "600001"})
    assert clash.status_code == 409


def test_subscriptions_keep_entry_order_and_duplicate_order_is_idempotent(client):
    mk_session(client)
    assert sub(client, "B", 100, 1000).status_code == 201
    assert sub(client, "A", 100, 1000).status_code == 201
    dup = sub(client, "A", 100, 1000)
    assert dup.status_code == 200
    orders = client.get("/sessions/S/subscriptions").json()["orders"]
    assert [o["order_no"] for o in orders] == ["B", "A"]
    assert [o["seq"] for o in orders] == [1, 2]
    bad = sub(client, "A", 99, 1000)
    assert bad.status_code == 409


def test_query_order_reports_allocated_shares_and_cost(client):
    mk_session(client)
    sub(client, "A", 100, 100000)
    trade(client, 1, 40, 1234)
    view = order(client, "A").json()
    assert view["allocated_qty"] == 40
    assert view["remaining_qty"] == 60
    assert view["cost_cents"] == 40 * 1234
    assert view["allocations"] == [
        {"stream_no": 1, "qty": 40, "price_cents": 1234, "cost_cents": 49360}
    ]


# ---------------------------------------------------------------------------
# allocation order & gaps


def test_trades_fill_one_order_before_next_by_stream_number(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    sub(client, "B", 100, 0)
    trade(client, 1, 60, 1000)
    trade(client, 2, 80, 1000)
    a = order(client, "A").json()
    b = order(client, "B").json()
    assert a["allocated_qty"] == 100
    assert b["allocated_qty"] == 40
    assert [(x["stream_no"], x["qty"]) for x in a["allocations"]] == [(1, 60), (2, 40)]
    assert [(x["stream_no"], x["qty"]) for x in b["allocations"]] == [(2, 40)]


def test_gap_report_is_held_then_drained_when_gap_filled(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    held = trade(client, 2, 30, 1000).json()
    assert held["status"] == "queued"
    assert held["allocated_qty"] == 0
    assert order(client, "A").json()["allocated_qty"] == 0

    accepted = trade(client, 1, 70, 1000).json()
    assert accepted["status"] == "accepted"
    view = order(client, "A").json()
    assert view["allocated_qty"] == 100
    # stream 1 fills 70, queued stream 2 fills the last 30
    assert [(x["stream_no"], x["qty"]) for x in view["allocations"]] == [(1, 70), (2, 30)]
    trades = {t["stream_no"]: t for t in client.get("/sessions/S/trades").json()["trades"]}
    assert trades[2]["status"] == "active"
    assert trades[2]["allocated_qty"] == 30


def test_duplicate_stream_number_is_counted_once(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    first = trade(client, 1, 60, 1000)
    assert first.status_code == 201
    again = trade(client, 1, 60, 1000)
    assert again.status_code == 200
    assert again.json()["status"] == "duplicate"
    assert order(client, "A").json()["allocated_qty"] == 60
    conflict = trade(client, 1, 61, 1000)
    assert conflict.status_code == 409


def test_multiple_streams_fill_across_orders_in_sequence(client):
    mk_session(client)
    for no, qty in [("A", 50), ("B", 50), ("C", 50)]:
        sub(client, no, qty, 0)
    for i, q in enumerate([20, 40, 50, 40], start=1):
        trade(client, i, q, 1000)
    a, b, c = (order(client, n).json() for n in "ABC")
    assert (a["allocated_qty"], b["allocated_qty"], c["allocated_qty"]) == (50, 50, 50)
    assert [(x["stream_no"], x["qty"]) for x in a["allocations"]] == [(1, 20), (2, 30)]
    assert [(x["stream_no"], x["qty"]) for x in b["allocations"]] == [(2, 10), (3, 40)]
    assert [(x["stream_no"], x["qty"]) for x in c["allocations"]] == [(3, 10), (4, 40)]


def test_new_subscription_backfills_earlier_unallocated_shares(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    trade(client, 1, 150, 1000)  # 50 shares cannot be placed yet
    assert order(client, "A").json()["allocated_qty"] == 100
    sub(client, "B", 100, 0)
    b = order(client, "B").json()
    assert b["allocated_qty"] == 50
    assert [(x["stream_no"], x["qty"]) for x in b["allocations"]] == [(1, 50)]


# ---------------------------------------------------------------------------
# settlement


def test_settlement_receipt_uses_integer_cents_and_diff(client):
    mk_session(client)
    sub(client, "A", 100, 100_000)
    trade(client, 1, 100, 1_005)
    receipt = settle(client, "A").json()
    assert receipt["prepaid_cents"] == 100_000
    assert receipt["cost_cents"] == 100_500
    assert receipt["difference_cents"] == -500
    assert receipt["direction"] == "supplement"
    assert isinstance(receipt["difference_cents"], int)


def test_settlement_requires_full_coverage(client):
    mk_session(client)
    sub(client, "A", 100, 100_000)
    trade(client, 1, 99, 1000)
    r = settle(client, "A")
    assert r.status_code == 409
    assert r.json()["error"] == "insufficient_allocation"


def test_repeated_settlement_returns_original_receipt(client):
    mk_session(client)
    sub(client, "A", 10, 10_000)
    trade(client, 1, 10, 900)
    first = settle(client, "A").json()
    second = settle(client, "A").json()
    assert second == first
    receipts = client.get("/sessions/S").json()["receipts"]
    assert len(receipts) == 1


def test_settled_order_cannot_be_allocated_further(client):
    mk_session(client)
    sub(client, "A", 50, 0)
    trade(client, 1, 50, 1000)
    settle(client, "A")
    sub(client, "B", 50, 0)
    trade(client, 2, 80, 1000)  # 50 to B, 30 left over; must not revisit A
    a = order(client, "A").json()
    b = order(client, "B").json()
    assert a["allocated_qty"] == 50
    assert a["cost_cents"] == 50_000
    assert b["allocated_qty"] == 50


# ---------------------------------------------------------------------------
# corrections


def test_correction_changes_quantity_on_open_order(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    trade(client, 1, 60, 1000)
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 30, "price_cents": 1000}
    )
    assert trial.status_code == 201
    body = trial.json()
    assert body["admissible"] is True
    # trial does not change the books
    assert order(client, "A").json()["allocated_qty"] == 60

    commit = client.post(f"/sessions/S/corrections/{body['correction_id']}/commit")
    assert commit.status_code == 200
    assert commit.json()["status"] == "applied"
    assert order(client, "A").json()["allocated_qty"] == 30


def test_quantity_correction_reshuffles_later_orders(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    sub(client, "B", 100, 0)
    trade(client, 1, 100, 1000)
    trade(client, 2, 100, 1000)
    # A<-100, B<-100
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 40, "price_cents": 1000}
    ).json()
    client.post(f"/sessions/S/corrections/{trial['correction_id']}/commit")
    a, b = order(client, "A").json(), order(client, "B").json()
    assert a["allocated_qty"] == 100  # 40 from t1 + 60 from t2
    assert b["allocated_qty"] == 40   # t2 has 40 left after A is refilled


def test_correction_on_settled_cost_is_rejected_and_keeps_result(client):
    mk_session(client)
    sub(client, "A", 100, 100_000)
    trade(client, 1, 100, 1000)
    receipt = settle(client, "A").json()
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 100, "price_cents": 1200}
    )
    assert trial.status_code == 409
    assert trial.json()["error"] == "correction_rejected"
    # posted result intact
    assert settle(client, "A").json() == receipt
    assert order(client, "A").json()["cost_cents"] == 100_000


def test_quantity_reduction_below_settled_consumption_is_rejected(client):
    mk_session(client)
    sub(client, "A", 60, 60_000)
    trade(client, 1, 100, 1000)  # 60 -> A, 40 unallocated
    settle(client, "A")
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 50, "price_cents": 1000}
    )
    assert trial.status_code == 409
    assert trial.json()["details"]["settled_qty"] == 60


def test_correction_increasing_quantity_on_settled_trade_is_allowed_when_open_order_exists(client):
    mk_session(client)
    sub(client, "A", 60, 60_000)
    sub(client, "B", 100, 0)
    trade(client, 1, 100, 1000)  # A 60, B 40
    settle(client, "A")
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 130, "price_cents": 1000}
    ).json()
    client.post(f"/sessions/S/corrections/{trial['correction_id']}/commit")
    a, b = order(client, "A").json(), order(client, "B").json()
    assert a["cost_cents"] == 60_000  # settled cost frozen
    assert b["allocated_qty"] == 70   # 100-60 settled + 30 extra


def test_commit_rechecks_against_books_changed_during_trial(client):
    """A settle that happens during the trial blocks the correction at commit."""
    mk_session(client)
    sub(client, "A", 100, 0)
    sub(client, "B", 100, 0)
    trade(client, 1, 100, 1000)  # A=100
    trade(client, 2, 100, 1000)  # B=100
    trial = client.post(
        "/sessions/S/trades/2/corrections", json={"qty": 80, "price_cents": 1000}
    ).json()
    assert trial["admissible"] is True  # at trial B is open and would just shrink
    # during the trial window B settles on the old books
    assert settle(client, "A").status_code == 200
    assert settle(client, "B").status_code == 200
    commit = client.post(f"/sessions/S/corrections/{trial['correction_id']}/commit")
    assert commit.status_code == 409
    assert commit.json()["error"] == "correction_rejected"
    # B's receipt still lists 100 shares / full cost
    receipt = client.get("/sessions/S/subscriptions/B/receipt").json()
    assert receipt["allocated_qty"] == 100
    assert receipt["cost_cents"] == 100_000


def test_trial_allows_reports_and_settlements_concurrently(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    sub(client, "B", 100, 0)
    trade(client, 1, 100, 1000)
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 90, "price_cents": 1000}
    ).json()
    # more reports accepted while trial is open
    r = trade(client, 2, 100, 1000)
    assert r.status_code == 201
    # B is now full on the pre-correction books (0 from t1? A took 100; t2 100->B)
    b = order(client, "B").json()
    assert b["allocated_qty"] == 100
    assert settle(client, "B").status_code == 200
    # commit now must not touch B's settled cost
    commit = client.post(f"/sessions/S/corrections/{trial['correction_id']}/commit")
    assert commit.status_code == 200
    b_after = order(client, "B").json()
    assert b_after["allocated_qty"] == 100
    assert b_after["cost_cents"] == 100_000


def test_correction_does_not_reread_settled_allocations(client):
    """Settled allocation rows keep their identity across later appends."""
    mk_session(client)
    sub(client, "A", 100, 0)
    trade(client, 1, 100, 1000)
    settle(client, "A")
    sub(client, "B", 1000, 0)

    conn = sqlite3.connect(client.db_path)
    conn.row_factory = sqlite3.Row
    before = [dict(r) for r in conn.execute(
        "SELECT * FROM allocations WHERE order_no='A' ORDER BY id"
    )]

    for i in range(2, 22):
        trade(client, i, 10, 1000 + i)

    after = [dict(r) for r in conn.execute(
        "SELECT * FROM allocations WHERE order_no='A' ORDER BY id"
    )]
    conn.close()
    assert after == before
    assert order(client, "A").json()["cost_cents"] == 100_000


def test_reapplying_same_correction_commit_is_idempotent(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    trade(client, 1, 60, 1000)
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 50, "price_cents": 1000}
    ).json()
    cid = trial["correction_id"]
    first = client.post(f"/sessions/S/corrections/{cid}/commit").json()
    second = client.post(f"/sessions/S/corrections/{cid}/commit").json()
    assert second["replayed"] is True
    assert second["result"] == first["result"]
    assert order(client, "A").json()["allocated_qty"] == 50


def test_correction_on_queued_trade_applies_when_gap_filled(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    trade(client, 2, 30, 1000)
    trial = client.post(
        "/sessions/S/trades/2/corrections", json={"qty": 45, "price_cents": 1100}
    )
    assert trial.status_code == 201
    client.post(f"/sessions/S/corrections/{trial.json()['correction_id']}/commit")
    trade(client, 1, 70, 1000)
    a = order(client, "A").json()
    assert a["allocated_qty"] == 100
    assert [(x["stream_no"], x["qty"], x["price_cents"]) for x in a["allocations"]] == [
        (1, 70, 1000),
        (2, 30, 1100),
    ]


def test_correction_can_change_only_quantity_or_only_price(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    trade(client, 1, 60, 1000)
    # price only
    t1 = client.post("/sessions/S/trades/1/corrections", json={"price_cents": 1200})
    assert t1.status_code == 201
    client.post(f"/sessions/S/corrections/{t1.json()['correction_id']}/commit")
    a = order(client, "A").json()
    assert a["allocated_qty"] == 60
    assert a["cost_cents"] == 60 * 1200
    # quantity only (price carried over)
    t2 = client.post("/sessions/S/trades/1/corrections", json={"qty": 40})
    assert t2.status_code == 201
    client.post(f"/sessions/S/corrections/{t2.json()['correction_id']}/commit")
    a = order(client, "A").json()
    assert a["allocated_qty"] == 40
    assert a["cost_cents"] == 40 * 1200
    bad = client.post("/sessions/S/trades/1/corrections", json={})
    assert bad.status_code == 422


def test_allocation_follows_stream_number_not_report_arrival(client):
    """A report held across a gap must be allocated before later arrivals."""
    mk_session(client)
    sub(client, "A", 100, 0)
    sub(client, "B", 100, 0)
    trade(client, 2, 80, 1000)   # queued
    trade(client, 3, 80, 1000)   # queued behind gap
    trade(client, 1, 60, 1000)   # closes gap: 1,2,3 allocate in order
    a, b = order(client, "A").json(), order(client, "B").json()
    assert a["allocated_qty"] == 100
    assert b["allocated_qty"] == 100
    assert [x["stream_no"] for x in a["allocations"]] == [1, 2]
    assert [x["stream_no"] for x in b["allocations"]] == [2, 3]


def test_correction_reshuffles_only_open_orders_between_settled_ones(client):
    mk_session(client)
    for no in ("A", "B", "C"):
        sub(client, no, 100, 0)
    for i in range(1, 4):
        trade(client, i, 100, 1000)
    assert settle(client, "A").status_code == 200
    assert settle(client, "C").status_code == 200
    ra = client.get("/sessions/S/subscriptions/A/receipt").json()
    rc = client.get("/sessions/S/subscriptions/C/receipt").json()

    trial = client.post(
        "/sessions/S/trades/2/corrections", json={"price_cents": 1200}
    )
    assert trial.status_code == 201
    client.post(f"/sessions/S/corrections/{trial.json()['correction_id']}/commit")

    a = order(client, "A").json()
    b = order(client, "B").json()
    c = order(client, "C").json()
    assert (a["allocated_qty"], a["cost_cents"]) == (100, 100_000)
    assert (c["allocated_qty"], c["cost_cents"]) == (100, 100_000)
    # B now takes all of stream 2 at the corrected price
    assert b["allocated_qty"] == 100
    assert b["cost_cents"] == 100 * 1200
    assert [(x["stream_no"], x["qty"]) for x in b["allocations"]] == [(2, 100)]
    # settled receipts are byte-identical
    assert client.get("/sessions/S/subscriptions/A/receipt").json() == ra
    assert client.get("/sessions/S/subscriptions/C/receipt").json() == rc


def test_increasing_settled_trade_feeds_leftover_to_open_orders(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    sub(client, "B", 100, 0)
    trade(client, 1, 100, 1000)
    trade(client, 2, 100, 1000)
    settle(client, "A")
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"qty": 150}
    ).json()
    client.post(f"/sessions/S/corrections/{trial['correction_id']}/commit")
    b = order(client, "B").json()
    assert b["allocated_qty"] == 100
    assert [(x["stream_no"], x["qty"]) for x in b["allocations"]] == [(1, 50), (2, 50)]


def test_trial_matched_flag_reports_drift_when_books_move(client):
    mk_session(client)
    sub(client, "A", 100, 0)
    trade(client, 1, 60, 1000)
    trial = client.post(
        "/sessions/S/trades/1/corrections", json={"price_cents": 1200}
    ).json()
    # a report during the trial shifts the open books
    trade(client, 2, 10, 1500)
    done = client.post(f"/sessions/S/corrections/{trial['correction_id']}/commit").json()
    assert done["status"] == "applied"
    assert done["trial_matched"] is False
    a = order(client, "A").json()
    assert a["allocated_qty"] == 70
    assert a["cost_cents"] == 60 * 1200 + 10 * 1500
