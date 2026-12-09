# PyLSM — Demo Guide

## What is this?

PyLSM is a **storage engine built from scratch in Python**. A storage engine is the core component inside databases like RocksDB, LevelDB, and Cassandra that is responsible for actually writing data to disk and reading it back — fast, safely, and correctly even after a crash.

This project implements the **LSM-Tree** (Log-Structured Merge-Tree) architecture, the same design used by production systems at Google, Meta, and Apple to handle billions of writes per day.

Everything — the file format, the crash recovery, the memory management, the compaction — was written from zero. No database library was used.

---

## What was built

### 1. Write-Ahead Log (WAL) — `pylsm/wal.py`

Before any write is acknowledged, it is appended to a binary log file on disk. If the process crashes mid-write, the log is replayed on the next startup to reconstruct exact state.

- Each record is packed as: `CRC32 (4B) | length (4B) | op_type (1B) | key_len (4B) | key | value`
- CRC32 checksum detects corruption. A partial record at the tail (power-cut scenario) is silently discarded — the client never got an ACK, so it is correct to drop it.
- Every write is followed by `fsync` to guarantee it actually reaches disk, not just the OS buffer.

### 2. Memtable — `pylsm/memtable.py`

An in-memory sorted dictionary that absorbs all incoming writes. Backed by `SortedDict` (a red-black tree), giving O(log n) writes and O(k) range reads.

- Deleted keys are not removed — they are replaced with a **tombstone** marker. This is critical: a tombstone in memory must shadow any older version of the same key that may exist on disk.
- When the memtable reaches a configured size limit (default 4 MB), it is flushed to disk as an SSTable.

### 3. SSTable (Sorted String Table) — `pylsm/sstable.py`

The immutable on-disk file format. Once written, an SSTable is never modified.

Custom binary layout:
```
[ Header      ]  magic bytes | version | entry count | bloom filter offset
[ Data Blocks ]  key_len | key | value_len | value  (sorted, repeated)
[ Bloom Bytes ]  serialized bloom filter
[ Index Block ]  sparse index: every 16th key + its byte offset in the file
[ Footer      ]  index offset | CRC32 of entire file | magic bytes
```

- The **sparse index** enables binary search: jump to the right block, then scan linearly — avoids reading the entire file.
- **CRC32 on the whole file** detects any corruption before data is served.
- Tombstones are stored as a special sentinel value (`0xFFFFFFFF`) so deletes persist across flushes.

### 4. Bloom Filter — `pylsm/bloom.py`

A probabilistic data structure that answers "is this key definitely NOT in this file?" with zero false negatives. Before reading an SSTable from disk, the bloom filter is checked — if it says no, the disk read is skipped entirely.

- Uses **double hashing** (MD5 + SHA-1) to generate k independent bit probes.
- Optimal bit count `m` and probe count `k` are derived mathematically from the expected number of keys and a 1% false positive rate target.
- Stored inside the SSTable file and loaded into memory when the file is opened.

### 5. Compaction — `pylsm/compaction.py`

Over time, multiple SSTable files accumulate on disk (L0). Compaction merges them into fewer, larger, non-overlapping files at L1. This is what keeps read performance from degrading.

- Runs on a **background daemon thread** — writes are never blocked waiting for compaction.
- Uses a **k-way merge via a min-heap**: pulls from all input iterators simultaneously, always taking the smallest key, and newer versions of a key win over older ones.
- Tombstones are dropped during compaction only when no older version of the key exists in deeper levels.
- Triggered automatically when L0 reaches 4 files, or every 30 seconds as a background sweep.

### 6. Storage Engine — `pylsm/engine.py`

The orchestrator that wires all components together.

**Write path:** `put(key, value)` → msgpack-encode the value → WAL append (fsync) → Memtable insert → if memtable full → flush to L0 SSTable → signal compaction thread.

**Read path (newest to oldest):** Memtable → L0 SSTables newest-first (bloom filter checked) → L1+ SSTables (bloom filter + sparse index binary search).

**Crash recovery:** On startup, the active WAL is replayed into a fresh memtable before any new operations are accepted.

### 7. REST API Server — `pylsm/server.py`

A FastAPI HTTP server exposing the engine over a REST interface. The engine itself has zero FastAPI dependency — the server is a thin wrapper.

| Method | Endpoint | Description |
|---|---|---|
| `PUT` | `/keys/{key}` | Write or overwrite a key |
| `GET` | `/keys/{key}` | Read a key (404 if not found) |
| `DELETE` | `/keys/{key}` | Delete a key |
| `GET` | `/scan?start=&end=` | Range scan, returns sorted results |
| `GET` | `/stats` | Engine internals snapshot |

---

## Setup

You need **Python 3.11** (not 3.10 or older).

```powershell
# Verify Python 3.11 is available
py -3.11 --version

# Install the package and all dependencies
py -3.11 -m pip install -e ".[dev]"
```

---

## Demo 1 — Python Shell (core engine directly)

```powershell
py -3.11
```

Paste this in the shell:

```python
from pylsm.engine import StorageEngine

# Open the engine (creates ./data directory with WAL, L0-L6 subdirs)
engine = StorageEngine(data_dir="./demo_data")

# Write keys — values can be any Python object (dict, list, string, int)
engine.put("user:1", {"name": "Alice", "role": "admin"})
engine.put("user:2", {"name": "Bob",   "role": "viewer"})
engine.put("user:3", {"name": "Carol", "role": "editor"})

# Read a key
print(engine.get("user:1"))    # {'name': 'Alice', 'role': 'admin'}
print(engine.get("user:99"))   # None — key not found

# Range scan (inclusive start, exclusive end — same as Python slicing)
for key, val in engine.scan("user:1", "user:3"):
    print(key, "→", val)
# user:1 → {'name': 'Alice', 'role': 'admin'}
# user:2 → {'name': 'Bob',   'role': 'viewer'}

# Delete a key (writes a tombstone, does not immediately remove from disk)
engine.delete("user:2")
print(engine.get("user:2"))    # None — tombstone hides it

# Engine internals
print(engine.stats())
# {'memtable_size_bytes': ..., 'memtable_entries': 3,
#  'sstable_counts_by_level': [0, 0, ...], 'total_sstables': 0}

engine.close()
```

**What to show:** point out that `./demo_data/wal/` now contains a binary WAL file. Open it in a hex viewer — you can see the raw bytes of every write. The `./demo_data/L0/` directory will contain `.sst` files after enough writes to trigger a flush.

---

## Demo 2 — Crash Recovery

This shows the WAL doing its job.

```python
from pylsm.engine import StorageEngine

# Write some data, then close cleanly
engine = StorageEngine(data_dir="./crash_demo")
engine.put("session:abc", {"user": "alice", "token": "xyz"})
engine.put("session:def", {"user": "bob",   "token": "123"})
engine._wal_writer._fh.flush()   # simulate crash: don't call engine.close()
del engine                        # process "crashes"

# Restart — engine replays the WAL on __init__
engine2 = StorageEngine(data_dir="./crash_demo")
print(engine2.get("session:abc"))   # {'user': 'alice', 'token': 'xyz'} — survived the crash
print(engine2.get("session:def"))   # {'user': 'bob',   'token': '123'} — survived the crash
engine2.close()
```

---

## Demo 3 — REST API

**Terminal 1:** start the server

```powershell
py -3.11 -m uvicorn pylsm.server:app --reload
```

You should see:
```
INFO:     Uvicorn running on http://127.0.0.1:8000
INFO:     Application startup complete.
```

**Terminal 2:** interact with it (these `curl` commands work in cmd.exe, PowerShell, and Git Bash)

```cmd
:: Write a key
curl -s -X PUT http://localhost:8000/keys/product:42 -H "Content-Type: application/json" -d "{\"value\": {\"name\": \"Widget\", \"price\": 9.99, \"stock\": 100}}"

:: Read it back
curl -s http://localhost:8000/keys/product:42
:: {"key":"product:42","value":{"name":"Widget","price":9.99,"stock":100}}

:: Try a missing key — returns HTTP 404
curl -s http://localhost:8000/keys/product:999
:: {"detail":"Key not found"}

:: Write more keys for a scan
curl -s -X PUT http://localhost:8000/keys/product:10 -H "Content-Type: application/json" -d "{\"value\": \"Alpha\"}"
curl -s -X PUT http://localhost:8000/keys/product:20 -H "Content-Type: application/json" -d "{\"value\": \"Beta\"}"
curl -s -X PUT http://localhost:8000/keys/product:30 -H "Content-Type: application/json" -d "{\"value\": \"Gamma\"}"

:: Range scan — returns all keys between product:1 and product:4 in sorted order
curl -s "http://localhost:8000/scan?start=product:1&end=product:4"

:: Delete a key
curl -s -X DELETE http://localhost:8000/keys/product:42
curl -s http://localhost:8000/keys/product:42
:: {"detail":"Key not found"}

:: Engine internals — shows memtable size, SSTable counts per level
curl -s http://localhost:8000/stats
```

**Swagger UI:** open `http://localhost:8000/docs` in your browser for a clickable interface to all endpoints with built-in forms.

---

## Demo 4 — Benchmarks (PyLSM vs SQLite vs dict)

```powershell
py -3.11 benchmarks/run.py --ops 10000
```

This runs 8 workloads against three backends and prints a comparison table:

| Workload | dict (in-memory) | PyLSM | sqlite3 (WAL) |
|---|---|---|---|
| 1. Sequential write | ... ops/s | ... ops/s | ... ops/s |
| 2. Random write | ... | ... | ... |
| 3. Sequential read | ... | ... | ... |
| 4. Random read | ... | ... | ... |
| 5. Mixed 50/50 R+W | ... | ... | ... |
| 6. Range scan | ... | ... | ... |
| 7. Overwrite | ... | ... | ... |
| 8. Delete-heavy | ... | ... | ... |

To save results to a file:

```powershell
py -3.11 benchmarks/run.py --ops 50000 --output results.txt
```

**What to show:** PyLSM outperforms SQLite on write-heavy workloads because LSM-Trees are designed to turn random writes into sequential disk appends. SQLite wins on random reads due to B-Tree structure being optimized for point lookups.

---

## Demo 5 — Test Suite

```powershell
py -3.11 -m pytest tests/ -v
```

Tests cover every component in isolation and end-to-end:

- `test_wal.py` — CRC checking, crash recovery, partial tail record handling
- `test_memtable.py` — tombstone shadowing, range scans, size accounting
- `test_sstable.py` — binary format, sparse index lookups, bloom filter integration
- `test_bloom.py` — false positive rate, serialization round-trip
- `test_compaction.py` — k-way merge correctness, tombstone dropping rules
- `test_engine.py` — full write/read/delete/scan lifecycle, WAL replay after crash
- `test_api.py` — all REST endpoints via HTTP test client

---

## File layout after running

```
demo_data/
  wal/
    wal-00000001.log    ← binary WAL file (one per active memtable)
  L0/
    0000000001.sst      ← flushed SSTables (written when memtable hits 4 MB)
  L1/
    0000000002.sst      ← compacted SSTables (merged from L0 by background thread)
  L2/ … L6/            ← deeper levels (populated by future compaction phases)
```

---

## Environment variables (server configuration)

| Variable | Default | Description |
|---|---|---|
| `PYLSM_DATA_DIR` | `./data` | Where WAL and SSTable files are stored |
| `PYLSM_MEMTABLE_MB` | `4` | Flush memtable to disk when it reaches this size |
| `PYLSM_COMPACTION` | `true` | Set to `false` to disable background compaction thread |

Example:

```cmd
set PYLSM_DATA_DIR=C:\mydata
set PYLSM_MEMTABLE_MB=16
py -3.11 -m uvicorn pylsm.server:app
```
