"""
Commerce Pulse — real-time e-commerce command center.

A read-only intelligence layer on top of the order pipeline:
  * WebSocket /ws            live scored order feed (pushed, not polled)
  * REST /api/*              warehouse aggregates for the dashboard charts
  * POST /api/ask            natural-language analytics via Gemini
  * GET  /                   the command-center dashboard (single self-contained page)

It never writes to the warehouse and uses its own Kafka consumer group, so it is
completely non-invasive to the existing producer/consumer/Airflow pipeline.
"""
from __future__ import annotations

import asyncio
import pathlib

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

import ai
import db
import simulate
from stream import hub, start_stream

app = FastAPI(title="Commerce Pulse", version="1.0")
STATIC = pathlib.Path(__file__).parent / "static"


@app.on_event("startup")
async def _startup() -> None:
    db.wait_for_db()
    hub.bind_loop(asyncio.get_running_loop())
    start_stream()
    # periodic stats heartbeat to every client (orders/sec, live totals)
    asyncio.create_task(_heartbeat())


async def _heartbeat() -> None:
    while True:
        await asyncio.sleep(2)
        hub._broadcast(hub.snapshot())


# --------------------------------------------------------------------------- #
# WebSocket: live scored order feed
# --------------------------------------------------------------------------- #
@app.websocket("/ws")
async def ws(websocket: WebSocket) -> None:
    await websocket.accept()
    await hub.connect(websocket)
    # prime the new client with the current picture
    await websocket.send_json(hub.snapshot())
    for e in list(hub.tape)[:20][::-1]:
        await websocket.send_json({"type": "event", **e})
    try:
        while True:
            await websocket.receive_text()  # keepalive / ignore inbound
    except WebSocketDisconnect:
        await hub.disconnect(websocket)
    except Exception:
        await hub.disconnect(websocket)


# --------------------------------------------------------------------------- #
# REST metrics (warehouse aggregates)
# --------------------------------------------------------------------------- #
@app.get("/api/health")
def health() -> dict:
    try:
        db.summary()
        ok = True
    except Exception:
        ok = False
    return {"status": "ok" if ok else "degraded", "ai_enabled": ai.enabled()}


@app.get("/api/summary")
def summary():
    return {**db.summary(), **{"quality": db.data_quality()}}


@app.get("/api/revenue-by-hour")
def revenue_by_hour(hours: int = 24):
    return db.revenue_by_hour(hours)


@app.get("/api/top-products")
def top_products(limit: int = 8):
    return db.top_products(limit)


@app.get("/api/top-customers")
def top_customers(limit: int = 8):
    return db.top_customers(limit)


@app.get("/api/etl-runs")
def etl_runs(limit: int = 15):
    return db.etl_runs(limit)


# --------------------------------------------------------------------------- #
# AI analyst
# --------------------------------------------------------------------------- #
class Ask(BaseModel):
    question: str


@app.post("/api/ask")
def ask(body: Ask):
    try:
        return ai.ask(body.question)
    except ai.AIError as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


# --------------------------------------------------------------------------- #
# Demo: inject a fraud burst into the real stream
# --------------------------------------------------------------------------- #
@app.post("/api/simulate/fraud")
def simulate_fraud():
    try:
        return simulate.simulate_fraud()
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


# --------------------------------------------------------------------------- #
# Dashboard
# --------------------------------------------------------------------------- #
@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")
