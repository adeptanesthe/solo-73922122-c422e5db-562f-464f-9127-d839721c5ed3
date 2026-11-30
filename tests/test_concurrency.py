"""Concurrency: parallel writers serialize through SQLite's write lock, and
the commit-time revalidation is atomic with respect to settlements that a
concurrent request posts.
"""

from __future__ import annotations

import threading

import pytest

from app import db, service


def test_concurrent_trade_reports_are_all_counted_once(tmp_path):
    path = str(tmp_path / "conc.db")
    conn = db.connect(path)
    db.init_db(conn)
    service.create_session(conn, "S", "600000")
    service.add_subscription(conn, "S", "A", 1000, 0)
    conn.close()

    barrier = threading.Barrier(8)
    errors: list[BaseException] = []

    def worker(start: int) -> None:
        c = db.connect(path)
        try:
            barrier.wait()
            for n in range(start, 100, 8):
                service.report_trade(c, "S", n, 1, 1000)
        except BaseException as exc:  # noqa: BLE001 - surfaced below
            errors.append(exc)
        finally:
            c.close()

    threads = [threading.Thread(target=worker, args=(i + 1,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, errors
    check = db.connect(path)
    view = service.get_order_view(check, "S", "A")
    assert view["allocated_qty"] == 99
    assert check.execute("SELECT COUNT(*) AS n FROM trades").fetchone()["n"] == 99
    assert check.execute("SELECT COUNT(*) AS n FROM allocations").fetchone()["n"] > 0
    check.close()


def test_commit_revalidates_against_concurrent_settlement(tmp_path):
    """Simulate a settlement landing between trial and commit.

    We open the trial, then settle the order the correction would disturb,
    then commit.  The commit must observe the settled books and be rejected.
    """
    path = str(tmp_path / "rev.db")
    conn = db.connect(path)
    db.init_db(conn)
    service.create_session(conn, "S", "600000")
    service.add_subscription(conn, "S", "A", 100, 0)
    service.add_subscription(conn, "S", "B", 100, 0)
    service.report_trade(conn, "S", 1, 100, 1000)
    service.report_trade(conn, "S", 2, 100, 1000)

    trial = service.preview_correction(conn, "S", 2, 100, 1200)  # price change on B's trade
    assert trial["admissible"] is True
    # A different request settles B on the pre-correction books.
    service.settle_order(conn, "S", "B")
    receipt_before = service.get_receipt(conn, "S", "B")

    from app.errors import DomainError

    with pytest.raises(DomainError) as excinfo:
        service.commit_correction(conn, "S", trial["correction_id"])
    assert excinfo.value.status_code == 409
    assert service.get_receipt(conn, "S", "B") == receipt_before
    conn.close()


def test_trial_and_new_report_do_not_conflict_and_commit_still_valid(tmp_path):
    path = str(tmp_path / "ok.db")
    conn = db.connect(path)
    db.init_db(conn)
    service.create_session(conn, "S", "600000")
    service.add_subscription(conn, "S", "A", 100, 0)
    service.report_trade(conn, "S", 1, 60, 1000)

    trial = service.preview_correction(conn, "S", 1, 80, 1000)  # grow the trade
    # A report during the trial changes the open books; the correction is
    # still admissible and commits against the *current* books.
    service.report_trade(conn, "S", 2, 10, 1500)
    out = service.commit_correction(conn, "S", trial["correction_id"])
    assert out["status"] == "applied"
    view = service.get_order_view(conn, "S", "A")
    assert view["allocated_qty"] == 90  # 80 from trade 1 + 10 from trade 2
    conn.close()
