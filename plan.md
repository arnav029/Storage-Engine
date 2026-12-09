# PyLSM Development Plan

## Project Structure

```
Storage-Engine/
├── pylsm/
│   ├── __init__.py          # Public API: exports StorageEngine
│   ├── engine.py            # StorageEngine — top-level orchestrator
│   ├── wal.py               # Write-Ahead Log
│   ├── memtable.py          # In-memory sorted structure
│   ├── sstable.py           # SSTable writer + reader
│   ├── bloom.py             # Bloom filter
│   ├── compaction.py        # Leveled compaction background thread
│   └── server.py            # FastAPI REST layer (thin wrapper only)
├── tests/
│   ├── test_wal.py
│   ├── test_memtable.py
│   ├── test_sstable.py
│   ├── test_bloom.py
│   ├── test_compaction.py
│   ├── test_engine.py
│   └── test_api.py
├── benchmarks/
│   └── run.py
├── data/                    # gitignored — runtime SSTable + WAL files
├── pyproject.toml
└── README.md
```

**Key architectural rule:** `pylsm/engine.py` has zero knowledge of FastAPI. `pylsm/server.py` has zero knowledge of disk formats. The boundary is clean.

---

## Phase 1 — Core Engine (Weeks 1–3)

Build in this exact order. Each module depends on the ones above it.

---

### Step 1: Project Scaffolding

- `pyproject.toml` with dependencies: `sortedcontainers`, `msgpack`, `pytest`
- `pylsm/__init__.py` with `from pylsm.engine import StorageEngine`
- `data/` in `.gitignore`

---

### Step 2: `pylsm/wal.py` — Write-Ahead Log

**Record format (fixed):**
```
| CRC32 (4B) | record_len (4B) | op_type (1B) | key_len (4B) | key (N bytes) | value (M bytes) |
```
- `record_len` = `1 + 4 + len(key) + len(value)` (everything after the first 8 bytes)
- `op_type`: `PUT = 0x01`, `DELETE = 0x02`
- `value` is msgpack-encoded before being passed to WAL (WAL stores raw bytes — it does not know about msgpack)
- CRC32 covers everything after the CRC field itself

**Key behaviors:**
- `WALWriter.append(op_type, key: bytes, value: bytes)` — struct-pack the record, fsync
- `WALReader.replay()` — iterate records; on CRC mismatch or short read at tail, `logger.warning(...)` and stop (don't raise)
- WAL files are named `wal-{sequence:08d}.log` and live in `data/wal/`
- One active WAL per live memtable; old WAL deleted after its memtable is flushed to disk

**Tests (`test_wal.py`):**
- Round-trip: write N records, replay, assert all recovered
- Partial write: truncate the file mid-record, assert replay discards it with a warning and returns all prior records intact
- CRC corruption: flip a byte, assert that record is dropped and prior records are intact

---

### Step 3: `pylsm/memtable.py` — In-Memory Sorted Structure

**Internals:**
- Backed by `sortedcontainers.SortedDict`
- Tombstone sentinel: module-level constant `TOMBSTONE = object()` — stored as the value for deleted keys
- Size tracking: maintain a running `_size_bytes` counter; approximate (`len(key) + len(msgpack_value)`)

**Interface:**
```python
class Memtable:
    def put(self, key: str, raw_value: bytes) -> None
    def delete(self, key: str) -> None           # stores TOMBSTONE
    def get(self, key: str) -> bytes | None      # None = not found, check SSTables
                                                  # caller must handle TOMBSTONE
    def scan(self, start: str, end: str, include_end: bool = False) -> Iterator[tuple[str, bytes]]
    def is_full(self, threshold_bytes: int) -> bool
    def flush_entries(self) -> Iterator[tuple[str, bytes | TOMBSTONE]]  # sorted, for SSTable writer
    @property
    def size_bytes(self) -> int
```

**Tests (`test_memtable.py`):**
- Put/get round-trip
- Delete returns TOMBSTONE sentinel
- Overwrite returns latest value
- `scan()` inclusive-start, exclusive-end (verify with boundary keys)
- `is_full()` triggers at correct byte threshold

---

### Step 4: `pylsm/sstable.py` — SSTable Writer + Reader

**File naming:** `data/L{level}/{seq:010d}.sst`

**Binary file layout:**
```
[ Header Block        ]  magic (4B) | version (1B) | entry_count (4B) | bloom_offset (8B)
[ Data Blocks         ]  key_len(4B) | key | value_len(4B) | value  (repeated, sorted)
[ Sparse Index Block  ]  index_entry_count(4B) | [ key_len(4B) | key | file_offset(8B) ] * N
[ Footer              ]  index_offset(8B) | file_checksum(4B) | magic (4B)
```

- Magic bytes: `b'\xPY\xLS\xM1'` (4 bytes, catches wrong-file opens)
- Bloom filter bytes written at `bloom_offset` (filled with zeros in Phase 1, replaced in Phase 2)
- Sparse index: every 16th key (configurable `index_stride=16`)
- Values stored as raw bytes (msgpack-encoded by the caller — SSTable is format-agnostic)
- Tombstones: `value_len = 0xFFFFFFFF` (sentinel for deleted key — no value bytes follow)

**Classes:**
```python
class SSTableWriter:
    def write(self, data_dir: Path, level: int, seq: int,
              entries: Iterator[tuple[str, bytes | TOMBSTONE]]) -> SSTableMeta

class SSTableReader:
    def __init__(self, path: Path)
    def get(self, key: str) -> bytes | TOMBSTONE | None   # None = not in file
    def scan(self, start: str, end: str, include_end: bool = False) -> Iterator[...]
    def min_key(self) -> str
    def max_key(self) -> str

@dataclass
class SSTableMeta:
    path: Path
    level: int
    seq: int
    min_key: str
    max_key: str
    entry_count: int
```

**Tests (`test_sstable.py`):**
- Write 1000 entries, read back all keys including boundary keys
- Tombstone round-trip: written as tombstone, read back as tombstone
- Keys not in file return `None`
- Sparse index binary search is exercised (key at index boundary, key between index entries)
- Corrupt footer raises on open

---

### Step 5: `pylsm/engine.py` — StorageEngine (Phase 1)

**Initialization and crash recovery:**
```python
class StorageEngine:
    def __init__(self, data_dir: str = './data', memtable_size_mb: int = 4)
```
On `__init__`:
1. Create `data/wal/`, `data/L0/`, `data/L1/` directories if absent
2. Scan `data/wal/` for WAL files; replay the latest active WAL into a fresh `Memtable`
3. Scan `data/L0/` and `data/L1/` for existing SSTables, build in-memory list of `SSTableMeta` sorted by sequence (newest first within each level)

**Write path:**
```python
def put(self, key: str, value: Any) -> None:
    raw = msgpack.packb(value, use_bin_type=True)
    self._wal.append(PUT, key.encode(), raw)
    self._memtable.put(key, raw)
    if self._memtable.is_full(self._threshold_bytes):
        self._flush_memtable()

def delete(self, key: str) -> None:
    self._wal.append(DELETE, key.encode(), b'')
    self._memtable.delete(key)
```

**Read path:**
```python
def get(self, key: str) -> Any | None:
    # 1. Check memtable
    result = self._memtable.get(key)
    if result is TOMBSTONE: return None
    if result is not None: return msgpack.unpackb(result, raw=False)
    # 2. Check L0 SSTables newest-first (no bloom filter yet in Phase 1)
    for reader in reversed(self._l0_readers):
        result = reader.get(key)
        if result is TOMBSTONE: return None
        if result is not None: return msgpack.unpackb(result, raw=False)
    # 3. Check L1+ (Phase 1: linear scan; Phase 2: range-routed)
    ...
    return None
```

**Flush (`_flush_memtable`):**
1. Write memtable entries to a new L0 SSTable via `SSTableWriter`
2. Delete the WAL file
3. Create a new WAL file (increment sequence)
4. Reset memtable to empty

**Note:** Phase 1 does not include compaction — L0 files accumulate until Phase 2.

**Tests (`test_engine.py`):**
- Put then get returns correct value
- Delete then get returns None
- Overwrite returns latest value
- Put 10,000 keys, kill engine (close without flush), reopen — all keys present (WAL recovery)
- Flush is triggered: put enough data to exceed 4MB threshold, verify L0 SSTable created and WAL reset
- Keys spanning both memtable and L0 SSTable are found correctly

---

## Phase 2 — Production Features (Weeks 4–6)

---

### Step 6: `pylsm/bloom.py` — Bloom Filter

**Math:**
- Given `n` (expected keys) and `p` (target FPR, default 0.01):
  - `m = ceil(-n * ln(p) / (ln(2)^2))` — optimal bit array size
  - `k = round((m / n) * ln(2))` — optimal hash function count
- **Double hashing** to generate `k` probes from two base hashes:
  - `h1 = int(hashlib.md5(key).hexdigest(), 16)`
  - `h2 = int(hashlib.sha1(key).hexdigest(), 16)`
  - Probe `i`: `(h1 + i * h2) % m`
- Uses `bitarray` for memory-efficient bit storage

**Interface:**
```python
class BloomFilter:
    def __init__(self, expected_keys: int, false_positive_rate: float = 0.01)
    def add(self, key: str) -> None
    def might_contain(self, key: str) -> bool
    def to_bytes(self) -> bytes
    @classmethod
    def from_bytes(cls, data: bytes) -> BloomFilter
```

**Integration:** `SSTableWriter` builds the bloom filter as it writes entries, serializes it into the SSTable at `bloom_offset`. `SSTableReader` deserializes it on open and exposes `reader.bloom`.

**Tests (`test_bloom.py`):**
- Zero false negatives: every added key returns `might_contain=True`
- False positive rate within bounds: test with 10,000 non-added keys, measure FPR ≤ 1.5%
- Serialization round-trip: `to_bytes()` then `from_bytes()` preserves all positives

---

### Step 7: `pylsm/compaction.py` — Leveled Compaction

**Trigger conditions (checked after every flush):**
- L0 file count ≥ 4 (configurable `l0_compaction_threshold`)
- OR periodic background check every 30 seconds

**`CompactionThread`:**
```python
class CompactionThread(threading.Thread):
    def __init__(self, engine: StorageEngine)
    def run(self) -> None     # daemon loop: wait for trigger, compact, sleep
    def trigger(self) -> None # called by engine after flush
    def stop(self) -> None    # graceful shutdown
```

**L0 → L1 merge algorithm:**
1. Lock L0 file list briefly to snapshot the list
2. Identify L1 SSTables whose key range overlaps any L0 file
3. Open all selected L0 + overlapping L1 readers
4. k-way merge via `heapq.merge`: for same key, newest sequence wins; tombstones dropped only if no older version exists in higher levels
5. Write merged output as new L1 SSTable(s) (split at ~32MB target file size)
6. Build bloom filter for each new L1 SSTable during the write pass
7. Atomically swap: add new L1 files, remove old L0 + superseded L1 files, delete from disk
8. Check if L1 now exceeds 40MB → schedule L1→L2 compaction

**Concurrency model:**
- Engine uses a `threading.Lock` around `_sstable_manifest` updates (flush + compaction both modify it)
- Reads do NOT hold the lock — they snapshot the reader list at the start of each read

**Tests (`test_compaction.py`):**
- Write enough keys to trigger L0 flush 5 times; assert compaction runs and L0 file count drops
- Key written in L0, compacted to L1 — still readable
- Tombstone in L0, original key in L1 — after compaction, key not readable and tombstone gone
- Duplicate key across multiple L0 files — compaction keeps only newest value

---

### Step 8: Wire Bloom Filters into Read Path

Update `engine.py` `get()` to call `reader.bloom.might_contain(key)` before binary searching any SSTable. No other engine interface changes.

---

### Step 9: `pylsm/server.py` — FastAPI REST API

Standalone server: `uvicorn pylsm.server:app`. One `StorageEngine` singleton initialized at startup from env vars.

**Endpoints:**

| Method | Path | Status Codes |
|--------|------|-------------|
| `GET` | `/keys/{key}` | 200 (found), 404 (missing) |
| `PUT` | `/keys/{key}` body: `{"value": ...}` | 204 (written) |
| `DELETE` | `/keys/{key}` | 204 (tombstoned) |
| `GET` | `/scan?start=&end=&include_end=false` | 200 `{"results": [[k,v],...]}` |
| `GET` | `/stats` | 200 memtable size, L0 count, total SSTable count |

**Tests (`test_api.py`):** use FastAPI `TestClient`. Cover each endpoint including 404 and edge cases.

---

### Step 10: `benchmarks/run.py` — Benchmark Suite

Compare PyLSM vs `sqlite3` (WAL mode) vs `dict` across all 8 workloads from PRD Section 6.

```
python benchmarks/run.py --ops 100000 --output results.txt
```

Capture results in `README.md` benchmark section.

---

## Phase 3 — Stretch Goals (Weeks 7+)

| Feature | Key design note |
|---------|----------------|
| **Snapshots** | Assign monotonic `sequence_number` to each write; `snapshot()` returns current seq; reads filter by `max_seq` |
| **TTL / Key Expiry** | Store `expire_at` (Unix timestamp) in msgpack envelope alongside value; compaction drops expired entries |
| **Block Compression** | Compress each data block with `zlib` before write; flag in block header; transparent decompress on read |
| **Size-Tiered Compaction** | `CompactionStrategy` ABC; `SizeTieredStrategy` groups similarly-sized SSTables rather than using levels |

---

## Dependencies

```toml
# pyproject.toml
[project]
dependencies = [
    "sortedcontainers>=2.4",
    "msgpack>=1.0",
    "bitarray>=2.8",
    "fastapi>=0.110",
    "uvicorn[standard]",
]

[tool.pytest.ini_options]
testpaths = ["tests"]
```

---

## Implementation Order (strict)

```
Step 1:  Project scaffolding
Step 2:  wal.py
Step 3:  memtable.py
Step 4:  sstable.py           (bloom_offset placeholder — zeros for now)
Step 5:  engine.py Phase 1    (WAL + memtable + flush + crash recovery)
── Phase 1 complete ──
Step 6:  bloom.py             → backfill into sstable.py
Step 7:  compaction.py
Step 8:  engine.py read path  (bloom filter check wired in)
Step 9:  server.py
Step 10: benchmarks/run.py
── Phase 2 complete ──
```

Steps 2–5 are the critical path. Steps 6–10 are parallelizable once Step 5 is stable.

---

## Non-Obvious Design Notes

**Tombstone compaction safety:** Tombstones are dropped during compaction only if no older version of the key exists in a higher level. Dropping a tombstone from L0 while an older version still sits in L1 would cause that old value to resurface on reads. This is the same invariant RocksDB enforces via snapshot sequence tracking.

**SSTable bloom slot from day one:** The bloom filter byte offset is reserved in the SSTable header in Phase 1 (filled with zeros). This avoids having to rewrite the file format — and all existing SSTable files — when bloom filters are added in Phase 2.

**Engine is async-agnostic by design:** The storage engine is a pure synchronous Python library. FastAPI calls it synchronously (or via `run_in_executor`). The compaction background thread uses `threading`, not `asyncio`. This means the engine can be used outside of any web framework context without modification.
