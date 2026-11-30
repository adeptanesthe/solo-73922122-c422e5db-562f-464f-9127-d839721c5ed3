"""Settlement engine.

Concepts
--------
* A *session* processes exactly one ETF constituent stock.  Subscriptions
  (申购单) are recorded in subscription order and carry the substituted
  share quantity (替代股数) and the pre-collected cash (预收款, integer
  cents).
* *Trade reports* (代买成交回报) are numbered 1, 2, 3, ... per session.  A
  report is accepted only at the next expected number; reports beyond a gap
  are queued (留存) and allocated once the gap is filled.
* Trades are allocated strictly by stream number to subscriptions strictly
  by subscription order, filling one subscription before touching the next.
* A fully covered subscription may be settled (核定).  The receipt records
  prepaid - cost as an integer number of cents.  Re-sending settlement
  returns the original receipt.
* Settled allocations are frozen.  A correction of trade quantity or unit
  price is first priced as a trial (试算) and later committed.  The commit
  decision is made against the books as they stand *inside the commit
  transaction*, so reports and settlements that happened during the trial
  window take precedence.  A correction that would underfill a settled
  order or change its cost is returned and the posted result is preserved.

Allocation model
----------------
Let ``S`` be the set of settled subscriptions and ``O`` the rest.  The books
always satisfy this invariant:

    for each active trade (in stream order), the shares already booked to
    settled orders are frozen; every remaining share is distributed to the
    open subscriptions in subscription order (fill one before the next).

The report-append path maintains the invariant incrementally: it reads the
new trade and the open subscriptions only, and never re-reads settled
trades or their allocations.  Corrections and late subscriptions rebuild
only the *open* part of the books (settled rows are never touched), which
is the expensive path and is never on the append path.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Any

from .errors import DomainError, conflict, not_found

# ---------------------------------------------------------------------------
# small helpers


def utcnow() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _log(conn: sqlite3.Connection, session: str, kind: str, payload: dict[str, Any]) -> None:
    conn.execute(
        "INSERT INTO events(session, kind, payload, at) VALUES (?,?,?,?)",
        (session, kind, json.dumps(payload, ensure_ascii=False, sort_keys=True), utcnow()),
    )


def _session(conn: sqlite3.Connection, session: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM session_state WHERE session=?", (session,)).fetchone()
    if row is None:
        raise not_found("session", session=session)
    return row


def _order(conn: sqlite3.Connection, session: str, order_no: str) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM subscriptions WHERE session=? AND order_no=?", (session, order_no)
    ).fetchone()
    if row is None:
        raise not_found("order", session=session, order_no=order_no)
    return row


def _trade_by_stream(conn: sqlite3.Connection, session: str, stream_no: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM trades WHERE session=? AND stream_no=?", (session, stream_no)
    ).fetchone()


def _orders(conn: sqlite3.Connection, session: str) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM subscriptions WHERE session=? ORDER BY seq", (session,)
    ).fetchall()


def _active_trades(conn: sqlite3.Connection, session: str) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM trades WHERE session=? AND status='active' ORDER BY stream_no",
        (session,),
    ).fetchall()


def _cursor_for(orders: list[sqlite3.Row], allocated: dict[str, tuple[int, str]]) -> int:
    """Smallest seq of an order that is neither settled nor full; else max+1."""
    max_seq = max((o["seq"] for o in orders), default=0)
    for o in orders:
        qty, status = allocated[o["order_no"]]
        if status != "settled" and qty < o["substitute_qty"]:
            return o["seq"]
    return max_seq + 1


def _set_cursor(conn: sqlite3.Connection, session: str, cursor: int) -> None:
    conn.execute("UPDATE session_state SET cursor_seq=? WHERE session=?", (cursor, session))


def _recompute_cursor(conn: sqlite3.Connection, session: str) -> int:
    row = conn.execute(
        """
        SELECT MIN(seq) AS s FROM subscriptions
        WHERE session=? AND status <> 'settled' AND allocated_qty < substitute_qty
        """,
        (session,),
    ).fetchone()
    mx = conn.execute(
        "SELECT COALESCE(MAX(seq),0) AS m FROM subscriptions WHERE session=?", (session,)
    ).fetchone()["m"]
    cursor = row["s"] if row["s"] is not None else mx + 1
    _set_cursor(conn, session, cursor)
    return cursor


def _allocations_of_order(
    conn: sqlite3.Connection, session: str, order_no: str
) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT t.stream_no, a.qty, a.price_cents, a.cost_cents
        FROM allocations a JOIN trades t ON t.id = a.trade_id
        WHERE a.session=? AND a.order_no=?
        ORDER BY t.stream_no, a.id
        """,
        (session, order_no),
    ).fetchall()
    return [dict(r) for r in rows]


def _receipt_of(conn: sqlite3.Connection, session: str, order_no: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT body FROM receipts WHERE session=? AND order_no=? ORDER BY version DESC LIMIT 1",
        (session, order_no),
    ).fetchone()
    return json.loads(row["body"]) if row else None


def _order_view(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    session = row["session"]
    return {
        "session": session,
        "order_no": row["order_no"],
        "seq": row["seq"],
        "substitute_qty": row["substitute_qty"],
        "allocated_qty": row["allocated_qty"],
        "remaining_qty": max(row["substitute_qty"] - row["allocated_qty"], 0),
        "cost_cents": row["cost_cents"],
        "prepaid_cents": row["prepaid_cents"],
        "status": row["status"],
        "receipt": _receipt_of(conn, session, row["order_no"]),
        "allocations": _allocations_of_order(conn, session, row["order_no"]),
    }


def _trade_view(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "stream_no": row["stream_no"],
        "qty": row["qty"],
        "price_cents": row["price_cents"],
        "allocated_qty": row["allocated_qty"],
        "status": row["status"],
        "active_version": row["active_version"],
    }


# ---------------------------------------------------------------------------
# sessions & subscriptions


def create_session(
    conn: sqlite3.Connection, session: str, constituent_code: str
) -> tuple[dict[str, Any], bool]:
    from . import db

    with db.write_tx(conn):
        row = conn.execute("SELECT * FROM session_state WHERE session=?", (session,)).fetchone()
        if row is not None:
            meta = conn.execute(
                "SELECT constituent_code FROM session_meta WHERE session=?", (session,)
            ).fetchone()
            if meta is not None and meta["constituent_code"] != constituent_code:
                raise conflict(
                    "session_conflict",
                    "session already exists for a different constituent",
                    session=session,
                    constituent_code=meta["constituent_code"],
                )
            return {
                "session": session,
                "constituent_code": meta["constituent_code"] if meta else None,
                "next_stream_no": row["next_stream"],
                "status": "existing",
            }, False
        now = utcnow()
        conn.execute(
            "INSERT INTO session_state(session, next_stream, cursor_seq, created_at) VALUES (?,?,?,?)",
            (session, 1, 1, now),
        )
        conn.execute(
            "INSERT INTO session_meta(session, constituent_code, created_at) VALUES (?,?,?)",
            (session, constituent_code, now),
        )
        _log(conn, session, "session_created", {"constituent_code": constituent_code})
        return {
            "session": session,
            "constituent_code": constituent_code,
            "next_stream_no": 1,
            "status": "created",
        }, True


def add_subscription(
    conn: sqlite3.Connection, session: str, order_no: str, substitute_qty: int, prepaid_cents: int
) -> tuple[dict[str, Any], bool]:
    from . import db

    with db.write_tx(conn):
        _session(conn, session)
        existing = conn.execute(
            "SELECT * FROM subscriptions WHERE session=? AND order_no=?", (session, order_no)
        ).fetchone()
        if existing is not None:
            if (existing["substitute_qty"], existing["prepaid_cents"]) == (
                substitute_qty,
                prepaid_cents,
            ):
                return _order_view(conn, existing), False
            raise conflict(
                "order_conflict",
                "order number already recorded with different quantities",
                order_no=order_no,
                substitute_qty=existing["substitute_qty"],
                prepaid_cents=existing["prepaid_cents"],
            )
        seq = conn.execute(
            "SELECT COALESCE(MAX(seq),0)+1 AS s FROM subscriptions WHERE session=?", (session,)
        ).fetchone()["s"]
        status = "filled" if substitute_qty == 0 else "open"
        conn.execute(
            """
            INSERT INTO subscriptions(session, order_no, seq, substitute_qty, prepaid_cents,
                                      allocated_qty, cost_cents, status, created_at)
            VALUES (?,?,?,?,?,0,0,?,?)
            """,
            (session, order_no, seq, substitute_qty, prepaid_cents, status, utcnow()),
        )
        _log(
            conn,
            session,
            "subscription_recorded",
            {
                "order_no": order_no,
                "seq": seq,
                "substitute_qty": substitute_qty,
                "prepaid_cents": prepaid_cents,
            },
        )
        # A late subscription can still be covered by shares that earlier
        # trades left unallocated; rebuild the open part of the books so the
        # batch-fill invariant holds.  Settled rows are untouched.
        if _active_trades(conn, session):
            _reproject_open(conn, session)
        return _order_view(conn, _order(conn, session, order_no)), True


# ---------------------------------------------------------------------------
# report append & allocation


def _allocate_trade(
    conn: sqlite3.Connection,
    session: str,
    trade_id: int,
    version: int,
    qty: int,
    price_cents: int,
) -> int:
    """Allocate one newly active trade against open subscriptions only.

    Hot append path: it reads the session cursor and the subscription table,
    and writes new allocation rows.  It never reads settled trades, their
    allocations, or version history.
    """
    remaining = qty
    cursor = _session(conn, session)["cursor_seq"]
    while remaining > 0:
        row = conn.execute(
            """
            SELECT order_no, seq, substitute_qty, allocated_qty
            FROM subscriptions
            WHERE session=? AND seq >= ? AND status <> 'settled'
              AND allocated_qty < substitute_qty
            ORDER BY seq LIMIT 1
            """,
            (session, cursor),
        ).fetchone()
        if row is None:
            break
        take = min(remaining, row["substitute_qty"] - row["allocated_qty"])
        cost = take * price_cents
        conn.execute(
            """
            INSERT INTO allocations(session, trade_id, version, order_no, qty, price_cents,
                                    cost_cents, created_at)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (session, trade_id, version, row["order_no"], take, price_cents, cost, utcnow()),
        )
        new_alloc = row["allocated_qty"] + take
        new_status = "filled" if new_alloc >= row["substitute_qty"] else "open"
        conn.execute(
            """
            UPDATE subscriptions SET allocated_qty=?, cost_cents=cost_cents+?, status=?
            WHERE session=? AND order_no=?
            """,
            (new_alloc, cost, new_status, session, row["order_no"]),
        )
        remaining -= take
        cursor = row["seq"] + 1
    _recompute_cursor(conn, session)
    return qty - remaining


def _activate(conn: sqlite3.Connection, session: str, trade: sqlite3.Row) -> int:
    allocated = _allocate_trade(
        conn, session, trade["id"], trade["active_version"], trade["qty"], trade["price_cents"]
    )
    conn.execute(
        "UPDATE trades SET allocated_qty=?, status='active', updated_at=? WHERE id=?",
        (allocated, utcnow(), trade["id"]),
    )
    return allocated


def report_trade(
    conn: sqlite3.Connection, session: str, stream_no: int, qty: int, price_cents: int
) -> tuple[dict[str, Any], bool]:
    """Return (payload, is_new).  ``is_new`` is False for an identical replay."""
    from . import db

    with db.write_tx(conn):
        state = _session(conn, session)
        existing = _trade_by_stream(conn, session, stream_no)
        if existing is not None:
            if (existing["qty"], existing["price_cents"]) == (qty, price_cents):
                return {
                    "status": "duplicate",
                    "stream_no": stream_no,
                    "qty": qty,
                    "price_cents": price_cents,
                    "allocated_qty": existing["allocated_qty"],
                    "trade_status": existing["status"],
                    "note": "identical replay ignored; counted once",
                }, False
            raise conflict(
                "stream_conflict",
                "stream number already reported with different figures; use a correction",
                stream_no=stream_no,
                reported_qty=existing["qty"],
                reported_price_cents=existing["price_cents"],
            )

        if stream_no < state["next_stream"]:
            raise conflict(
                "stream_conflict",
                "stream number precedes the processed range but was not found",
                stream_no=stream_no,
            )

        now = utcnow()
        next_stream = state["next_stream"]
        is_next = stream_no == next_stream
        cur = conn.execute(
            """
            INSERT INTO trades(session, stream_no, qty, price_cents, allocated_qty,
                               status, active_version, created_at, updated_at)
            VALUES (?,?,?,?,0,?,1,?,?)
            """,
            (session, stream_no, qty, price_cents, "active" if is_next else "queued", now, now),
        )
        trade_id = cur.lastrowid
        conn.execute(
            """
            INSERT INTO trade_versions(trade_id, version, qty, price_cents, status, created_at)
            VALUES (?,?,?,?,?,?)
            """,
            (trade_id, 1, qty, price_cents, "active", now),
        )
        _log(
            conn,
            session,
            "trade_reported",
            {"stream_no": stream_no, "qty": qty, "price_cents": price_cents, "processed": is_next},
        )

        if not is_next:
            conn.execute("UPDATE session_state SET next_stream=? WHERE session=?", (next_stream, session))
            return {
                "status": "queued",
                "stream_no": stream_no,
                "qty": qty,
                "price_cents": price_cents,
                "allocated_qty": 0,
                "trade_status": "queued",
                "waiting_for_stream_no": next_stream,
                "note": "held until the missing stream numbers arrive",
            }, True

        allocated = _activate(conn, session, _trade_by_stream(conn, session, stream_no))
        next_stream += 1
        # Drain the contiguous queue that was waiting on this gap.
        while True:
            queued = conn.execute(
                "SELECT * FROM trades WHERE session=? AND stream_no=? AND status='queued'",
                (session, next_stream),
            ).fetchone()
            if queued is None:
                break
            _activate(conn, session, queued)
            next_stream += 1
        conn.execute("UPDATE session_state SET next_stream=? WHERE session=?", (next_stream, session))
        return {
            "status": "accepted",
            "stream_no": stream_no,
            "qty": qty,
            "price_cents": price_cents,
            "allocated_qty": allocated,
            "trade_status": "active",
            "next_stream_no": next_stream,
        }, True


# ---------------------------------------------------------------------------
# queries


def get_order_view(conn: sqlite3.Connection, session: str, order_no: str) -> dict[str, Any]:
    from . import db

    with db.snapshot(conn):
        _session(conn, session)
        return _order_view(conn, _order(conn, session, order_no))


def get_session_view(conn: sqlite3.Connection, session: str) -> dict[str, Any]:
    from . import db

    with db.snapshot(conn):
        state = _session(conn, session)
        meta = conn.execute(
            "SELECT constituent_code FROM session_meta WHERE session=?", (session,)
        ).fetchone()
        orders = _orders(conn, session)
        trades = conn.execute(
            "SELECT * FROM trades WHERE session=? ORDER BY stream_no", (session,)
        ).fetchall()
        return {
            "session": session,
            "constituent_code": meta["constituent_code"] if meta else None,
            "next_stream_no": state["next_stream"],
            "queued_stream_nos": [t["stream_no"] for t in trades if t["status"] == "queued"],
            "cursor_seq": state["cursor_seq"],
            "orders": [_order_view(conn, o) for o in orders],
            "trades": [_trade_view(t) for t in trades],
            "receipts": [
                json.loads(r["body"])
                for r in conn.execute(
                    "SELECT body FROM receipts WHERE session=? ORDER BY created_at", (session,)
                ).fetchall()
            ],
        }


def get_receipt(conn: sqlite3.Connection, session: str, order_no: str) -> dict[str, Any]:
    from . import db

    with db.snapshot(conn):
        _session(conn, session)
        _order(conn, session, order_no)
        receipt = _receipt_of(conn, session, order_no)
        if receipt is None:
            raise not_found("receipt", session=session, order_no=order_no)
        return receipt


# ---------------------------------------------------------------------------
# settlement


def settle_order(conn: sqlite3.Connection, session: str, order_no: str) -> dict[str, Any]:
    from . import db

    with db.write_tx(conn):
        _session(conn, session)
        order = _order(conn, session, order_no)
        existing = _receipt_of(conn, session, order_no)
        if existing is not None:
            # Re-sent settlement returns the original receipt, byte for byte.
            return existing
        if order["allocated_qty"] < order["substitute_qty"]:
            raise conflict(
                "insufficient_allocation",
                "order is not fully covered by allocated trades",
                order_no=order_no,
                allocated_qty=order["allocated_qty"],
                substitute_qty=order["substitute_qty"],
                shortfall_qty=order["substitute_qty"] - order["allocated_qty"],
            )
        lines = _allocations_of_order(conn, session, order_no)
        cost = sum(line["cost_cents"] for line in lines)
        if cost != order["cost_cents"]:
            raise RuntimeError("ledger inconsistency: order cost does not match allocations")
        prepaid = order["prepaid_cents"]
        difference = prepaid - cost
        settled_at = utcnow()
        body = {
            "session": session,
            "order_no": order_no,
            "version": 1,
            "status": "settled",
            "settled_at": settled_at,
            "substitute_qty": order["substitute_qty"],
            "allocated_qty": order["allocated_qty"],
            "prepaid_cents": prepaid,
            "cost_cents": cost,
            "difference_cents": difference,
            "direction": "refund" if difference > 0 else ("supplement" if difference < 0 else "even"),
            "allocations": lines,
        }
        conn.execute(
            """
            INSERT INTO receipts(session, order_no, version, status, body, created_at)
            VALUES (?,?,?,?,?,?)
            """,
            (session, order_no, 1, "settled", json.dumps(body, ensure_ascii=False), settled_at),
        )
        conn.execute(
            "UPDATE subscriptions SET status='settled' WHERE session=? AND order_no=?",
            (session, order_no),
        )
        _recompute_cursor(conn, session)
        _log(
            conn,
            session,
            "order_settled",
            {
                "order_no": order_no,
                "cost_cents": cost,
                "prepaid_cents": prepaid,
                "difference_cents": difference,
            },
        )
        return body


# ---------------------------------------------------------------------------
# projection used by corrections & late subscriptions


def _settled_consumption(conn: sqlite3.Connection, session: str) -> dict[int, int]:
    rows = conn.execute(
        """
        SELECT a.trade_id AS tid, COALESCE(SUM(a.qty),0) AS qty
        FROM allocations a
        JOIN subscriptions s ON s.session=a.session AND s.order_no=a.order_no
        WHERE a.session=? AND s.status='settled'
        GROUP BY a.trade_id
        """,
        (session,),
    ).fetchall()
    return {r["tid"]: r["qty"] for r in rows}


def _project(
    conn: sqlite3.Connection,
    session: str,
    target: sqlite3.Row | None,
    new_qty: int,
    new_price: int,
) -> dict[str, Any]:
    """Project the books with ``target`` replaced by the new figures.

    Settled orders keep every booked share and cost.  Remaining shares of
    each active trade (in stream order) are distributed to open orders in
    subscription order.  ``target=None`` means "keep every trade as is".
    """
    orders = _orders(conn, session)
    trades = _active_trades(conn, session)
    settled_qty = _settled_consumption(conn, session)
    if target is not None and target["status"] == "queued":
        # Not yet in the allocation stream: nothing to recompute.
        return {
            "rebuild": False,
            "allocations": [],
            "trade_alloc": {target["id"]: 0},
            "target_version": target["active_version"] + 1,
            "order_after": {
                o["order_no"]: {
                    "allocated_qty": o["allocated_qty"],
                    "cost_cents": o["cost_cents"],
                    "status": o["status"],
                    "remaining_qty": max(o["substitute_qty"] - o["allocated_qty"], 0),
                }
                for o in orders
            },
            "cursor_seq": _session(conn, session)["cursor_seq"],
        }

    open_orders = [o for o in orders if o["status"] != "settled"]
    state: dict[str, dict[str, Any]] = {
        o["order_no"]: {"allocated_qty": 0, "cost_cents": 0, "status": "open"}
        for o in open_orders
    }
    allocs: list[tuple[int, int, str, int, int, int]] = []
    trade_alloc: dict[int, int] = {}
    ptr = 0

    for t in trades:
        is_target = target is not None and t["id"] == target["id"]
        qty = new_qty if is_target else t["qty"]
        price = new_price if is_target else t["price_cents"]
        version = target["active_version"] + 1 if is_target else t["active_version"]
        consumed = settled_qty.get(t["id"], 0)
        avail = max(qty - consumed, 0)
        while avail > 0:
            while ptr < len(open_orders):
                o = open_orders[ptr]
                if state[o["order_no"]]["allocated_qty"] >= o["substitute_qty"]:
                    ptr += 1
                else:
                    break
            if ptr >= len(open_orders):
                break
            o = open_orders[ptr]
            st = state[o["order_no"]]
            need = o["substitute_qty"] - st["allocated_qty"]
            take = min(avail, need)
            st["allocated_qty"] += take
            st["cost_cents"] += take * price
            allocs.append((t["id"], version, o["order_no"], take, price, take * price))
            avail -= take
            if st["allocated_qty"] >= o["substitute_qty"]:
                ptr += 1
        trade_alloc[t["id"]] = qty - avail

    order_after: dict[str, dict[str, Any]] = {}
    for o in orders:
        if o["status"] == "settled":
            order_after[o["order_no"]] = {
                "allocated_qty": o["allocated_qty"],
                "cost_cents": o["cost_cents"],
                "status": "settled",
                "remaining_qty": 0,
            }
        else:
            st = state[o["order_no"]]
            order_after[o["order_no"]] = {
                "allocated_qty": st["allocated_qty"],
                "cost_cents": st["cost_cents"],
                "status": "filled" if st["allocated_qty"] >= o["substitute_qty"] else "open",
                "remaining_qty": max(o["substitute_qty"] - st["allocated_qty"], 0),
            }

    cursor = _cursor_for(
        orders, {no: (v["allocated_qty"], v["status"]) for no, v in order_after.items()}
    )
    return {
        "rebuild": True,
        "allocations": allocs,
        "trade_alloc": trade_alloc,
        "target_version": (target["active_version"] + 1) if target is not None else None,
        "order_after": order_after,
        "cursor_seq": cursor,
    }


def _summary(
    conn: sqlite3.Connection,
    session: str,
    target: sqlite3.Row,
    new_qty: int,
    new_price: int,
    plan: dict[str, Any],
) -> dict[str, Any]:
    rows = []
    changed = []
    for o in _orders(conn, session):
        after = plan["order_after"][o["order_no"]]
        before = {
            "allocated_qty": o["allocated_qty"],
            "cost_cents": o["cost_cents"],
            "status": o["status"],
        }
        is_changed = (
            before["allocated_qty"] != after["allocated_qty"]
            or before["cost_cents"] != after["cost_cents"]
            or before["status"] != after["status"]
        )
        if is_changed:
            changed.append(o["order_no"])
        rows.append(
            {
                "order_no": o["order_no"],
                "before": before,
                "after": {
                    "allocated_qty": after["allocated_qty"],
                    "cost_cents": after["cost_cents"],
                    "status": after["status"],
                    "remaining_qty": after["remaining_qty"],
                },
                "changed": is_changed,
            }
        )
    return {
        "session": session,
        "stream_no": target["stream_no"],
        "target": {
            "before": {
                "qty": target["qty"],
                "price_cents": target["price_cents"],
                "allocated_qty": target["allocated_qty"],
            },
            "after": {
                "qty": new_qty,
                "price_cents": new_price,
                "allocated_qty": plan["trade_alloc"].get(target["id"], 0),
            },
        },
        "orders": rows,
        "changed_orders": changed,
        "changed_order_count": len(changed),
        "cursor_seq": plan["cursor_seq"],
    }


def _signature(summary: dict[str, Any]) -> str:
    stable = {
        "target": summary["target"]["after"],
        "orders": [
            [
                o["order_no"],
                o["after"]["allocated_qty"],
                o["after"]["cost_cents"],
                o["after"]["status"],
            ]
            for o in summary["orders"]
        ],
        "cursor_seq": summary["cursor_seq"],
    }
    return json.dumps(stable, ensure_ascii=False, sort_keys=True)


def _admissibility(
    conn: sqlite3.Connection,
    session: str,
    target: sqlite3.Row,
    new_qty: int,
    new_price: int,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return (plan, summary) or raise ``correction_rejected``.

    Settled orders must not become underfilled and their cost must not
    change.  Every settled allocation freezes both figures, so the test is:
    if this trade already contributed shares to settled orders, its price
    may not move and its quantity may not drop below that contribution.
    """
    if target["status"] == "active":
        settled_qty = _settled_consumption(conn, session).get(target["id"], 0)
        if settled_qty > 0 and new_price != target["price_cents"]:
            raise conflict(
                "correction_rejected",
                "price change would alter the cost of an already settled order",
                stream_no=target["stream_no"],
                settled_qty=settled_qty,
                posted_price_cents=target["price_cents"],
                requested_price_cents=new_price,
            )
        if new_qty < settled_qty:
            raise conflict(
                "correction_rejected",
                "quantity reduction would underfill an already settled order",
                stream_no=target["stream_no"],
                settled_qty=settled_qty,
                requested_qty=new_qty,
            )
    plan = _project(conn, session, target, new_qty, new_price)
    return plan, _summary(conn, session, target, new_qty, new_price, plan)


def _persist_projection(
    conn: sqlite3.Connection,
    session: str,
    plan: dict[str, Any],
    version_overrides: dict[int, int] | None = None,
) -> None:
    """Write a projection's *open* allocations; settled rows stay untouched."""
    if not plan["rebuild"]:
        return
    overrides = version_overrides or {}
    conn.execute(
        """
        DELETE FROM allocations
        WHERE session=? AND order_no IN
              (SELECT order_no FROM subscriptions WHERE session=? AND status <> 'settled')
        """,
        (session, session),
    )
    now = utcnow()
    for trade_id, alloc_version, order_no, qty, price, cost in plan["allocations"]:
        conn.execute(
            """
            INSERT INTO allocations(session, trade_id, version, order_no, qty, price_cents,
                                    cost_cents, created_at)
            VALUES (?,?,?,?,?,?,?,?)
            """,
            (session, trade_id, overrides.get(trade_id, alloc_version), order_no, qty, price,
             cost, now),
        )
    for trade_id, allocated in plan["trade_alloc"].items():
        conn.execute("UPDATE trades SET allocated_qty=? WHERE id=?", (allocated, trade_id))
    for o in _orders(conn, session):
        if o["status"] == "settled":
            continue
        after = plan["order_after"][o["order_no"]]
        conn.execute(
            """
            UPDATE subscriptions SET allocated_qty=?, cost_cents=?, status=?
            WHERE session=? AND order_no=?
            """,
            (after["allocated_qty"], after["cost_cents"], after["status"], session, o["order_no"]),
        )
    _set_cursor(conn, session, plan["cursor_seq"])


def _apply_plan(
    conn: sqlite3.Connection,
    session: str,
    target: sqlite3.Row,
    plan: dict[str, Any],
    new_qty: int,
    new_price: int,
) -> None:
    """Persist a correction projection, bumping the trade version if figures moved."""
    changed = (new_qty, new_price) != (target["qty"], target["price_cents"])
    version = target["active_version"]
    if changed:
        version += 1
        conn.execute(
            "UPDATE trade_versions SET status='superseded' WHERE trade_id=? AND version=?",
            (target["id"], target["active_version"]),
        )
        conn.execute(
            """
            INSERT INTO trade_versions(trade_id, version, qty, price_cents, status, reason, created_at)
            VALUES (?,?,?,?,?,?,?)
            """,
            (target["id"], version, new_qty, new_price, "active", "correction", utcnow()),
        )
        conn.execute(
            "UPDATE trades SET qty=?, price_cents=?, active_version=?, updated_at=? WHERE id=?",
            (new_qty, new_price, version, utcnow(), target["id"]),
        )
    _persist_projection(conn, session, plan, {target["id"]: version})


def _reproject_open(conn: sqlite3.Connection, session: str) -> None:
    """A late subscription may absorb shares earlier trades left unallocated."""
    plan = _project(conn, session, None, 0, 0)
    _persist_projection(conn, session, plan)


# ---------------------------------------------------------------------------
# correction lifecycle


def preview_correction(
    conn: sqlite3.Connection,
    session: str,
    stream_no: int,
    qty: int | None,
    price_cents: int | None,
) -> dict[str, Any]:
    from . import db

    rejected: dict[str, Any] | None = None
    payload: dict[str, Any] | None = None
    with db.write_tx(conn):
        _session(conn, session)
        target = _trade_by_stream(conn, session, stream_no)
        if target is None:
            raise not_found("trade", session=session, stream_no=stream_no)
        # A correction may change only the quantity, only the unit price, or
        # both; the untouched figure is carried over from the posted trade.
        new_qty = target["qty"] if qty is None else qty
        new_price = target["price_cents"] if price_cents is None else price_cents
        correction_id = uuid.uuid4().hex
        now = utcnow()
        try:
            plan, summary = _admissibility(conn, session, target, new_qty, new_price)
        except DomainError as exc:
            conn.execute(
                """
                INSERT INTO corrections(id, session, stream_no, qty, price_cents, status,
                                        reason, result, created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    correction_id,
                    session,
                    stream_no,
                    new_qty,
                    new_price,
                    "rejected",
                    exc.message,
                    json.dumps(exc.details, ensure_ascii=False),
                    now,
                    now,
                ),
            )
            _log(
                conn,
                session,
                "correction_rejected_at_trial",
                {"correction_id": correction_id, "stream_no": stream_no, "reason": exc.message},
            )
            rejected = {
                "correction_id": correction_id,
                "status": "rejected",
                "admissible": False,
                "reason": exc.message,
                "posted_result_preserved": True,
                **exc.details,
            }
        else:
            stored = {
                "summary": summary,
                "signature": _signature(summary),
                "new_qty": new_qty,
                "new_price_cents": new_price,
            }
            conn.execute(
                """
                INSERT INTO corrections(id, session, stream_no, qty, price_cents, status,
                                        reason, result, created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    correction_id,
                    session,
                    stream_no,
                    new_qty,
                    new_price,
                    "trial",
                    None,
                    json.dumps(stored, ensure_ascii=False),
                    now,
                    now,
                ),
            )
            _log(
                conn,
                session,
                "correction_trial_opened",
                {
                    "correction_id": correction_id,
                    "stream_no": stream_no,
                    "qty": new_qty,
                    "price_cents": new_price,
                },
            )
            payload = {
                "correction_id": correction_id,
                "status": "trial",
                "admissible": True,
                "stream_no": stream_no,
                "target": summary["target"],
                "changed_order_count": summary["changed_order_count"],
                "changed_orders": summary["changed_orders"],
                "orders": summary["orders"],
                "cursor_seq": summary["cursor_seq"],
                "note": "trial only; reports and settlements stay open until commit",
            }
    if rejected is not None:
        raise DomainError(
            409, "correction_rejected", "correction would change a settled result", rejected
        )
    assert payload is not None
    return payload


def _correction_view(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    return {
        "correction_id": row["id"],
        "session": row["session"],
        "stream_no": row["stream_no"],
        "qty": row["qty"],
        "price_cents": row["price_cents"],
        "status": row["status"],
        "reason": row["reason"],
        "result": json.loads(row["result"]) if row["result"] else None,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def get_correction(conn: sqlite3.Connection, session: str, correction_id: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT * FROM corrections WHERE id=? AND session=?", (correction_id, session)
    ).fetchone()
    if row is None:
        raise not_found("correction", session=session, correction_id=correction_id)
    return _correction_view(conn, row)


def list_corrections(conn: sqlite3.Connection, session: str) -> list[dict[str, Any]]:
    _session(conn, session)
    rows = conn.execute(
        "SELECT * FROM corrections WHERE session=? ORDER BY created_at, id", (session,)
    ).fetchall()
    return [_correction_view(conn, r) for r in rows]


def commit_correction(conn: sqlite3.Connection, session: str, correction_id: str) -> dict[str, Any]:
    from . import db

    rejected: dict[str, Any] | None = None
    payload: dict[str, Any] | None = None
    with db.write_tx(conn):
        row = conn.execute(
            "SELECT * FROM corrections WHERE id=? AND session=?", (correction_id, session)
        ).fetchone()
        if row is None:
            raise not_found("correction", session=session, correction_id=correction_id)
        if row["status"] == "applied":
            stored = json.loads(row["result"]) if row["result"] else {}
            return {
                "correction_id": correction_id,
                "status": "applied",
                "replayed": True,
                "result": stored,
            }
        if row["status"] != "trial":
            raise conflict(
                "correction_not_committable",
                f"correction is {row['status']} and cannot be committed",
                correction_id=correction_id,
                status=row["status"],
            )

        target = _trade_by_stream(conn, session, row["stream_no"])
        if target is None:
            raise not_found("trade", session=session, stream_no=row["stream_no"])
        now = utcnow()
        try:
            # Decide afresh against the books as they stand inside this
            # write transaction: reports and settlements during the trial
            # window take precedence over the trial projection.
            plan, summary = _admissibility(conn, session, target, row["qty"], row["price_cents"])
        except DomainError as exc:
            conn.execute(
                "UPDATE corrections SET status='rejected', reason=?, result=?, updated_at=? WHERE id=?",
                (exc.message, json.dumps(exc.details, ensure_ascii=False), now, correction_id),
            )
            _log(
                conn,
                session,
                "correction_rejected_at_commit",
                {"correction_id": correction_id, "reason": exc.message},
            )
            rejected = {
                "correction_id": correction_id,
                "status": "rejected",
                "admissible": False,
                "reason": exc.message,
                "posted_result_preserved": True,
                **exc.details,
            }
        else:
            trial = json.loads(row["result"]) if row["result"] else {}
            _apply_plan(conn, session, target, plan, row["qty"], row["price_cents"])
            actual_signature = _signature(summary)
            result = {
                "summary": summary,
                "signature": actual_signature,
                "new_qty": row["qty"],
                "new_price_cents": row["price_cents"],
                "applied_at": now,
            }
            conn.execute(
                "UPDATE corrections SET status='applied', result=?, updated_at=? WHERE id=?",
                (json.dumps(result, ensure_ascii=False), now, correction_id),
            )
            _log(
                conn,
                session,
                "correction_applied",
                {
                    "correction_id": correction_id,
                    "stream_no": row["stream_no"],
                    "qty": row["qty"],
                    "price_cents": row["price_cents"],
                },
            )
            payload = {
                "correction_id": correction_id,
                "status": "applied",
                "replayed": False,
                "stream_no": row["stream_no"],
                "target": summary["target"],
                "changed_order_count": summary["changed_order_count"],
                "changed_orders": summary["changed_orders"],
                "orders": summary["orders"],
                "trial_matched": trial.get("signature") == actual_signature,
                "result": result,
            }
    if rejected is not None:
        raise DomainError(
            409,
            "correction_rejected",
            "correction no longer admissible against the current books",
            rejected,
        )
    assert payload is not None
    return payload


def discard_correction(conn: sqlite3.Connection, session: str, correction_id: str) -> dict[str, Any]:
    from . import db

    with db.write_tx(conn):
        row = conn.execute(
            "SELECT * FROM corrections WHERE id=? AND session=?", (correction_id, session)
        ).fetchone()
        if row is None:
            raise not_found("correction", session=session, correction_id=correction_id)
        if row["status"] == "trial":
            conn.execute(
                "UPDATE corrections SET status='discarded', updated_at=? WHERE id=?",
                (utcnow(), correction_id),
            )
            _log(conn, session, "correction_discarded", {"correction_id": correction_id})
        status = conn.execute(
            "SELECT status FROM corrections WHERE id=?", (correction_id,)
        ).fetchone()["status"]
        return {"correction_id": correction_id, "status": status}
