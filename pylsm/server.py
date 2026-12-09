"""
FastAPI REST server for PyLSM.

Endpoints:
    GET    /keys/{key}                           → 200 {"key":k,"value":v} | 404
    PUT    /keys/{key}  body: {"value": ...}     → 204
    DELETE /keys/{key}                           → 204
    GET    /scan?start=&end=&include_end=false   → 200 {"results":[[k,v],...]}
    GET    /stats                                → 200 {memtable_size_bytes,...}

Configuration via environment variables:
    PYLSM_DATA_DIR      default: ./data
    PYLSM_MEMTABLE_MB   default: 4
    PYLSM_COMPACTION    default: true

Run with:  uvicorn pylsm.server:app
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from pylsm.engine import StorageEngine

_engine: StorageEngine | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _engine
    data_dir = os.environ.get("PYLSM_DATA_DIR", "./data")
    memtable_mb = int(os.environ.get("PYLSM_MEMTABLE_MB", "4"))
    enable_compaction = os.environ.get("PYLSM_COMPACTION", "true").lower() != "false"
    _engine = StorageEngine(
        data_dir=data_dir,
        memtable_size_mb=memtable_mb,
        enable_compaction=enable_compaction,
    )
    yield
    if _engine is not None:
        _engine.close()


app = FastAPI(title="PyLSM", lifespan=lifespan)


def _get_engine() -> StorageEngine:
    if _engine is None:
        raise RuntimeError("Engine not initialized")
    return _engine


class PutBody(BaseModel):
    value: Any


@app.get("/keys/{key}")
def get_key(key: str):
    val = _get_engine().get(key)
    if val is None:
        raise HTTPException(status_code=404, detail="Key not found")
    return {"key": key, "value": val}


@app.put("/keys/{key}", status_code=204)
def put_key(key: str, body: PutBody):
    _get_engine().put(key, body.value)


@app.delete("/keys/{key}", status_code=204)
def delete_key(key: str):
    _get_engine().delete(key)


@app.get("/scan")
def scan_keys(start: str, end: str, include_end: bool = False):
    results = list(_get_engine().scan(start, end, include_end))
    return {"results": results}


@app.get("/stats")
def stats():
    return _get_engine().stats()
