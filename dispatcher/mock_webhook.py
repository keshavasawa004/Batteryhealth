"""Local mock ticket webhook receiver for demo and integration verification."""

from __future__ import annotations

from typing import Any

import uvicorn
from fastapi import FastAPI

app = FastAPI(title="FirstTry Mock Ticket Webhook")
_tickets: list[dict[str, Any]] = []


@app.post("/tickets")
def create_ticket(payload: dict[str, Any]) -> dict[str, Any]:
    _tickets.append(payload)
    return {"accepted": True, "ticket_number": len(_tickets), "event_id": payload.get("event_id")}


@app.get("/tickets")
def list_tickets() -> dict[str, Any]:
    return {"count": len(_tickets), "tickets": _tickets}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8001)
