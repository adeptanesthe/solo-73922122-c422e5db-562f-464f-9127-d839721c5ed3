"""FastAPI application: sessions, subscriptions, trade reports, settlement,
corrections."""

from __future__ import annotations

import os
import sqlite3
from contextlib import asynccontextmanager
from typing import Iterator

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from . import db, service
from .errors import DomainError
from .models import CorrectionIn, SessionIn, SubscriptionIn, TradeIn

DB_PATH = os.environ.get("ETF_DB_PATH", os.path.join("data", "settlement.db"))


def get_conn() -> Iterator[sqlite3.Connection]:
    """One SQLite connection per request; writers serialize via BEGIN IMMEDIATE."""
    conn = db.connect(DB_PATH)
    try:
        yield conn
    finally:
        conn.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = db.connect(DB_PATH)
    db.init_db(conn)
    conn.close()
    yield


app = FastAPI(
    title="ETF cash-substitution settlement",
    version="1.0.0",
    description=(
        "Offline settlement API for one ETF constituent per session. Records "
        "subscriptions and buy-side trade reports, allocates trades to "
        "subscriptions by stream number, and issues cash-substitution receipts "
        "in integer cents."
    ),
    lifespan=lifespan,
)


@app.exception_handler(DomainError)
async def domain_error_handler(_: Request, exc: DomainError) -> JSONResponse:
    body: dict = {"error": exc.code, "message": exc.message}
    if exc.details:
        body["details"] = exc.details
    return JSONResponse(status_code=exc.status_code, content=body)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# sessions


@app.post("/sessions")
def create_session(body: SessionIn, conn: sqlite3.Connection = Depends(get_conn)) -> JSONResponse:
    payload, created = service.create_session(conn, body.session, body.constituent_code)
    return JSONResponse(status_code=201 if created else 200, content=payload)


@app.get("/sessions/{session}")
def get_session(session: str, conn: sqlite3.Connection = Depends(get_conn)) -> dict:
    return service.get_session_view(conn, session)


# ---------------------------------------------------------------------------
# subscriptions


@app.post("/sessions/{session}/subscriptions")
def add_subscription(
    session: str, body: SubscriptionIn, conn: sqlite3.Connection = Depends(get_conn)
) -> JSONResponse:
    payload, created = service.add_subscription(
        conn, session, body.order_no, body.substitute_qty, body.prepaid_cents
    )
    return JSONResponse(status_code=201 if created else 200, content=payload)


@app.get("/sessions/{session}/subscriptions")
def list_subscriptions(session: str, conn: sqlite3.Connection = Depends(get_conn)) -> dict:
    view = service.get_session_view(conn, session)
    return {"session": session, "orders": view["orders"]}


@app.get("/sessions/{session}/subscriptions/{order_no}")
def get_subscription(
    session: str, order_no: str, conn: sqlite3.Connection = Depends(get_conn)
) -> dict:
    return service.get_order_view(conn, session, order_no)


@app.post("/sessions/{session}/subscriptions/{order_no}/settle")
def settle(session: str, order_no: str, conn: sqlite3.Connection = Depends(get_conn)) -> dict:
    return service.settle_order(conn, session, order_no)


@app.get("/sessions/{session}/subscriptions/{order_no}/receipt")
def receipt(session: str, order_no: str, conn: sqlite3.Connection = Depends(get_conn)) -> dict:
    return service.get_receipt(conn, session, order_no)


# ---------------------------------------------------------------------------
# trade reports


@app.post("/sessions/{session}/trades")
def report_trade(
    session: str, body: TradeIn, conn: sqlite3.Connection = Depends(get_conn)
) -> JSONResponse:
    payload, created = service.report_trade(
        conn, session, body.stream_no, body.qty, body.price_cents
    )
    return JSONResponse(status_code=201 if created else 200, content=payload)


@app.get("/sessions/{session}/trades")
def list_trades(session: str, conn: sqlite3.Connection = Depends(get_conn)) -> dict:
    view = service.get_session_view(conn, session)
    return {
        "session": session,
        "next_stream_no": view["next_stream_no"],
        "queued_stream_nos": view["queued_stream_nos"],
        "trades": view["trades"],
    }


# ---------------------------------------------------------------------------
# corrections


@app.post("/sessions/{session}/trades/{stream_no}/corrections")
def open_correction(
    session: str, stream_no: int, body: CorrectionIn, conn: sqlite3.Connection = Depends(get_conn)
) -> JSONResponse:
    payload = service.preview_correction(conn, session, stream_no, body.qty, body.price_cents)
    return JSONResponse(status_code=201, content=payload)


@app.get("/sessions/{session}/corrections")
def list_corrections(session: str, conn: sqlite3.Connection = Depends(get_conn)) -> dict:
    return {"session": session, "corrections": service.list_corrections(conn, session)}


@app.get("/sessions/{session}/corrections/{correction_id}")
def get_correction(
    session: str, correction_id: str, conn: sqlite3.Connection = Depends(get_conn)
) -> dict:
    return service.get_correction(conn, session, correction_id)


@app.post("/sessions/{session}/corrections/{correction_id}/commit")
def commit_correction(
    session: str, correction_id: str, conn: sqlite3.Connection = Depends(get_conn)
) -> dict:
    return service.commit_correction(conn, session, correction_id)


@app.post("/sessions/{session}/corrections/{correction_id}/discard")
def discard_correction(
    session: str, correction_id: str, conn: sqlite3.Connection = Depends(get_conn)
) -> dict:
    return service.discard_correction(conn, session, correction_id)
