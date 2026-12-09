"""Tests for pylsm/server.py — FastAPI REST layer."""

import pytest
from fastapi.testclient import TestClient

from pylsm.server import app


@pytest.fixture
def client(tmp_path, monkeypatch):
    """Run the server with a fresh temp data directory via env vars."""
    monkeypatch.setenv("PYLSM_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("PYLSM_MEMTABLE_MB", "1")
    monkeypatch.setenv("PYLSM_COMPACTION", "false")
    with TestClient(app) as c:
        yield c


# ------------------------------------------------------------------
# GET /keys/{key}
# ------------------------------------------------------------------

def test_get_existing_key(client):
    client.put("/keys/hello", json={"value": "world"})
    resp = client.get("/keys/hello")
    assert resp.status_code == 200
    assert resp.json() == {"key": "hello", "value": "world"}


def test_get_missing_key_returns_404(client):
    resp = client.get("/keys/does-not-exist")
    assert resp.status_code == 404


def test_get_after_delete_returns_404(client):
    client.put("/keys/gone", json={"value": 42})
    client.delete("/keys/gone")
    resp = client.get("/keys/gone")
    assert resp.status_code == 404


# ------------------------------------------------------------------
# PUT /keys/{key}
# ------------------------------------------------------------------

def test_put_returns_204(client):
    resp = client.put("/keys/k", json={"value": "v"})
    assert resp.status_code == 204


def test_put_various_value_types(client):
    client.put("/keys/int", json={"value": 123})
    client.put("/keys/list", json={"value": [1, 2, 3]})
    client.put("/keys/dict", json={"value": {"a": 1}})

    assert client.get("/keys/int").json()["value"] == 123
    assert client.get("/keys/list").json()["value"] == [1, 2, 3]
    assert client.get("/keys/dict").json()["value"] == {"a": 1}


def test_overwrite_returns_new_value(client):
    client.put("/keys/x", json={"value": "first"})
    client.put("/keys/x", json={"value": "second"})
    assert client.get("/keys/x").json()["value"] == "second"


# ------------------------------------------------------------------
# DELETE /keys/{key}
# ------------------------------------------------------------------

def test_delete_returns_204(client):
    client.put("/keys/d", json={"value": "to-delete"})
    resp = client.delete("/keys/d")
    assert resp.status_code == 204


# ------------------------------------------------------------------
# GET /scan
# ------------------------------------------------------------------

def test_scan_returns_range(client):
    for i in range(10):
        client.put(f"/keys/scan:{i:02d}", json={"value": i})
    resp = client.get("/scan", params={"start": "scan:03", "end": "scan:07"})
    assert resp.status_code == 200
    results = resp.json()["results"]
    assert len(results) == 4
    assert results[0] == ["scan:03", 3]
    assert results[-1] == ["scan:06", 6]


def test_scan_include_end(client):
    for k, v in [("a", 1), ("b", 2), ("c", 3)]:
        client.put(f"/keys/{k}", json={"value": v})
    resp = client.get("/scan", params={"start": "a", "end": "b", "include_end": True})
    keys = [r[0] for r in resp.json()["results"]]
    assert "a" in keys and "b" in keys and "c" not in keys


def test_scan_empty_range(client):
    resp = client.get("/scan", params={"start": "zzz", "end": "zzz9"})
    assert resp.json()["results"] == []


# ------------------------------------------------------------------
# GET /stats
# ------------------------------------------------------------------

def test_stats_keys_present(client):
    resp = client.get("/stats")
    assert resp.status_code == 200
    data = resp.json()
    assert "memtable_size_bytes" in data
    assert "total_sstables" in data
    assert "sstable_counts_by_level" in data
