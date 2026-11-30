"""Randomized invariant checks.

A pseudo-random sequence of reports, subscriptions, settlements and
corrections is applied through the service layer.  After every step we
assert the ledger's global invariants:

* each order's allocated qty and cost equal the sum of its allocation rows;
* each trade's allocated qty equals the sum of its allocation rows;
* no allocation row exceeds what its trade can cover;
* allocations never exceed an order's substitute quantity;
* allocations respect stream order: for orders, the sequence of source
  stream numbers is non-decreasing;
* every settled order's allocation rows are byte-identical to the snapshot
  taken when it was settled;
* receipts never change after being issued.
"""

from __future__ import annotations

import random

import pytest

from app import db, service
from app.errors import DomainError


def check_invariants(conn, session, settled_snapshots, receipt_snapshots):
    orders = conn.execute(
        "SELECT * FROM subscriptions WHERE session=? ORDER BY seq", (session,)
    ).fetchall()
    trade_alloc = {
        r["trade_id"]: r["qty"]
        for r in conn.execute(
            "SELECT trade_id, SUM(qty) AS qty FROM allocations WHERE session=? GROUP BY trade_id",
            (session,),
        )
    }
    for t in conn.execute("SELECT * FROM trades WHERE session=?", (session,)):
        assert trade_alloc.get(t["id"], 0) == t["allocated_qty"]
        assert t["allocated_qty"] <= t["qty"]

    for o in orders:
        rows = conn.execute(
            """
            SELECT a.*, t.stream_no FROM allocations a JOIN trades t ON t.id=a.trade_id
            WHERE a.session=? AND a.order_no=? ORDER BY a.id
            """,
            (session, o["order_no"]),
        ).fetchall()
        assert sum(r["qty"] for r in rows) == o["allocated_qty"]
        assert sum(r["cost_cents"] for r in rows) == o["cost_cents"]
        assert all(r["cost_cents"] == r["qty"] * r["price_cents"] for r in rows)
        assert o["allocated_qty"] <= o["substitute_qty"]
        streams = [r["stream_no"] for r in rows]
        assert streams == sorted(streams)
        if o["status"] == "settled":
            assert [(r["id"], r["qty"], r["price_cents"]) for r in rows] == settled_snapshots[o["order_no"]]

    for order_no, body in receipt_snapshots.items():
        assert service.get_receipt(conn, session, order_no) == body


@pytest.mark.parametrize("seed", [1, 2, 3, 7, 11])
def test_randomized_ledger_invariants(tmp_path, seed):
    rng = random.Random(seed)
    conn = db.connect(str(tmp_path / f"fuzz-{seed}.db"))
    db.init_db(conn)
    session = "S"
    service.create_session(conn, session, "600000")

    order_of = {}
    for i in range(rng.randint(2, 5)):
        no = f"O{i}"
        order_of[i] = no
        service.add_subscription(conn, session, no, rng.choice([50, 80, 100]), rng.randint(0, 200_000))

    settled = {}
    receipts = {}
    next_stream = 1
    n_orders = len(order_of)

    for _ in range(120):
        action = rng.choices(
            ["report", "report", "report", "settle", "correct", "discard"],
            weights=[5, 5, 5, 2, 3, 1],
        )[0]
        try:
            if action == "report":
                # occasionally skip a number to create a gap
                stream = next_stream + (1 if rng.random() < 0.25 else 0)
                service.report_trade(
                    conn, session, stream, rng.randint(0, 70), rng.choice([1000, 1200, 950])
                )
                if stream == next_stream:
                    next_stream += 1
                    # a drained queue may pull the expected number forward
                    while service._trade_by_stream(conn, session, next_stream) is not None:
                        next_stream += 1
            elif action == "settle":
                no = order_of[rng.randrange(n_orders)]
                body = service.settle_order(conn, session, no)
                receipts[no] = body
                rows = conn.execute(
                    "SELECT id, qty, price_cents FROM allocations WHERE session=? AND order_no=? ORDER BY id",
                    (session, no),
                ).fetchall()
                settled[no] = [(r["id"], r["qty"], r["price_cents"]) for r in rows]
            elif action == "correct":
                count = conn.execute(
                    "SELECT COUNT(*) AS n FROM trades WHERE session=?", (session,)
                ).fetchone()["n"]
                if count:
                    row = conn.execute(
                        "SELECT stream_no FROM trades WHERE session=? ORDER BY RANDOM() LIMIT 1",
                        (session,),
                    ).fetchone()
                    trial = service.preview_correction(
                        conn,
                        session,
                        row["stream_no"],
                        rng.choice([None, rng.randint(0, 90)]),
                        rng.choice([None, rng.choice([1000, 1100, 1300])]),
                    )
                    if rng.random() < 0.6:
                        service.commit_correction(conn, session, trial["correction_id"])
                    else:
                        service.discard_correction(conn, session, trial["correction_id"])
            else:
                trials = service.list_corrections(conn, session)
                trials = [t for t in trials if t["status"] == "trial"]
                if trials:
                    service.discard_correction(conn, session, rng.choice(trials)["correction_id"])
        except DomainError:
            pass  # rejections are expected and must leave the ledger intact

        check_invariants(conn, session, settled, receipts)

    conn.close()
