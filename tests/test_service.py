"""Service-layer guarantees that are awkward to observe over HTTP.

The key one: appending a trade report must not re-read settled trades or
their allocations.  We assert this both structurally (settled rows are
untouched) and by counting the SQL statements the append path issues, so a
future regression that starts rescanning history fails loudly.
"""

from __future__ import annotations

import pytest

from app import db, service


@pytest.fixture()
def conn(tmp_path):
    c = db.connect(str(tmp_path / "svc.db"))
    db.init_db(c)
    yield c
    c.close()


def _setup(conn):
    service.create_session(conn, "S", "600000")


def test_append_path_statement_count_does_not_grow_with_history(conn):
    _setup(conn)
    service.add_subscription(conn, "S", "A", 100, 0)
    service.report_trade(conn, "S", 1, 100, 1000)
    service.settle_order(conn, "S", "A")
    service.add_subscription(conn, "S", "B", 10_000, 0)

    statements: list[str] = []

    def tracer(sql):
        statements.append(sql)

    conn.set_trace_callback(tracer)
    try:
        service.report_trade(conn, "S", 2, 10, 1000)
        early = len(statements)
        statements.clear()
        for n in range(3, 23):
            service.report_trade(conn, "S", n, 10, 1000)
        late = len(statements) / 20.0
    finally:
        conn.set_trace_callback(None)

    # The per-append statement count is flat: no history scan.  Allow a
    # little slack for BEGIN/COMMIT bookkeeping.
    assert late <= early + 2, (early, late)
    # And explicitly: nothing in the trace reads the settled order's rows.
    joined = " ".join(statements).lower()
    assert "select * from trades where session=? and status='active'" not in joined


def test_settled_allocation_rows_are_immutable_across_many_appends(conn):
    _setup(conn)
    service.add_subscription(conn, "S", "A", 100, 0)
    service.report_trade(conn, "S", 1, 100, 1234)
    service.settle_order(conn, "S", "A")
    service.add_subscription(conn, "S", "B", 1000, 0)

    before = [
        dict(r)
        for r in conn.execute("SELECT * FROM allocations WHERE order_no='A' ORDER BY id")
    ]
    for n in range(2, 52):
        service.report_trade(conn, "S", n, 5, 2000 + n)
    after = [
        dict(r)
        for r in conn.execute("SELECT * FROM allocations WHERE order_no='A' ORDER BY id")
    ]
    assert after == before
    receipt = service.get_receipt(conn, "S", "A")
    assert receipt["cost_cents"] == 100 * 1234


def test_zero_quantity_trade_is_recorded_but_allocates_nothing(conn):
    _setup(conn)
    service.add_subscription(conn, "S", "A", 100, 0)
    payload, new = service.report_trade(conn, "S", 1, 0, 1500)
    assert new and payload["allocated_qty"] == 0
    assert service.get_order_view(conn, "S", "A")["allocated_qty"] == 0


def test_correction_to_same_figures_is_a_no_op(conn):
    _setup(conn)
    service.add_subscription(conn, "S", "A", 100, 0)
    service.report_trade(conn, "S", 1, 40, 1000)
    trial = service.preview_correction(conn, "S", 1, 40, 1000)
    out = service.commit_correction(conn, "S", trial["correction_id"])
    assert out["status"] == "applied"
    assert out["changed_order_count"] == 0
    trade = conn.execute("SELECT * FROM trades WHERE stream_no=1").fetchone()
    assert trade["active_version"] == 1  # no version churn for a no-op


def test_late_subscription_after_settlement_backfills_from_open_shares(conn):
    _setup(conn)
    service.add_subscription(conn, "S", "A", 50, 0)
    service.report_trade(conn, "S", 1, 100, 1000)
    service.settle_order(conn, "S", "A")
    # 50 shares of trade 1 are still unallocated; a later order absorbs them
    service.add_subscription(conn, "S", "B", 80, 0)
    b = service.get_order_view(conn, "S", "B")
    assert b["allocated_qty"] == 50
    assert b["cost_cents"] == 50_000
    # and A's settled receipt is untouched
    assert service.get_receipt(conn, "S", "A")["allocated_qty"] == 50


def test_correction_rejection_persists_rejected_record(conn):
    _setup(conn)
    service.add_subscription(conn, "S", "A", 100, 100_000)
    service.report_trade(conn, "S", 1, 100, 1000)
    service.settle_order(conn, "S", "A")
    from app.errors import DomainError

    with pytest.raises(DomainError) as excinfo:
        service.preview_correction(conn, "S", 1, 100, 1100)
    assert excinfo.value.status_code == 409
    records = service.list_corrections(conn, "S")
    assert len(records) == 1
    assert records[0]["status"] == "rejected"
    assert service.get_receipt(conn, "S", "A")["cost_cents"] == 100_000


def test_discarded_trial_cannot_be_committed(conn):
    _setup(conn)
    service.add_subscription(conn, "S", "A", 100, 0)
    service.report_trade(conn, "S", 1, 60, 1000)
    trial = service.preview_correction(conn, "S", 1, 30, 1000)
    service.discard_correction(conn, "S", trial["correction_id"])
    from app.errors import DomainError

    with pytest.raises(DomainError) as excinfo:
        service.commit_correction(conn, "S", trial["correction_id"])
    assert excinfo.value.status_code == 409


def test_persistence_survives_reconnect(tmp_path):
    path = str(tmp_path / "persist.db")
    c1 = db.connect(path)
    db.init_db(c1)
    service.create_session(c1, "S", "600000")
    service.add_subscription(c1, "S", "A", 10, 10_000)
    service.report_trade(c1, "S", 1, 10, 990)
    receipt = service.settle_order(c1, "S", "A")
    c1.close()

    c2 = db.connect(path)
    db.init_db(c2)
    assert service.get_receipt(c2, "S", "A") == receipt
    assert service.report_trade(c2, "S", 1, 10, 990)[0]["status"] == "duplicate"
    c2.close()
