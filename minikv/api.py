"""Thin FastAPI layer over MiniKV. No logic lives here beyond HTTP
translation — the store is the product, the API is a demo surface."""

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .store import MiniKV


class ValueBody(BaseModel):
    # Pydantic model instead of a raw dict so a malformed body is rejected
    # with a 422 at the boundary instead of a KeyError inside the handler.
    value: object


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Lifespan (not module import time) so the WAL replay happens exactly
    # once, when the server actually starts, and close() runs on shutdown.
    app.state.store = MiniKV(
        wal_path=os.environ.get("MINIKV_WAL_PATH", "./minikv.log"),
        capacity=int(os.environ.get("MINIKV_CAPACITY", "1000")),
    )
    yield
    app.state.store.close()


app = FastAPI(title="minikv", lifespan=lifespan)


@app.get("/key/{k}")
def get_key(k: str, at: float | None = None):
    # ?at=<unix ts> = point-in-time read: the value as of that moment,
    # reconstructed from the WAL (toydb-style time travel).
    try:
        store = app.state.store
        value = store.get_at(k, at) if at is not None else store.get(k)
        return {"key": k, "value": value}
    except KeyError:
        raise HTTPException(status_code=404, detail="key not found")


@app.get("/key/{k}/history")
def key_history(k: str):
    history = app.state.store.history(k)
    if not history:
        raise HTTPException(status_code=404, detail="no recorded history for key")
    return {"key": k, "history": history}


@app.put("/key/{k}")
def put_key(k: str, body: ValueBody):
    app.state.store.set(k, body.value)
    return {"key": k, "value": body.value}


@app.delete("/key/{k}")
def delete_key(k: str):
    try:
        app.state.store.delete(k)
    except KeyError:
        raise HTTPException(status_code=404, detail="key not found")
    return {"deleted": k}


@app.get("/keys")
def list_keys():
    return {"keys": app.state.store.keys()}


@app.get("/stats")
def stats():
    store = app.state.store
    return {
        "keys": len(store),  # total live keys (disk-bounded, Bitcask model)
        "cache_size": store.cache_size,  # hot values currently in RAM
        "cache_capacity": store.capacity,
    }
