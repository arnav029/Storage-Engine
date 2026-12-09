# PyLSM — What Did We Build?

Think of this as a mini database engine, built from scratch in Python. No SQLite, no Postgres, no cheating. We built the actual guts of how a database stores and finds data on disk.

---

## The Big Picture — What Problem Are We Solving?

Imagine you have a billion sticky notes you need to store and look up later. You can't keep them all in your hands (memory is limited). You have to put them in filing cabinets (disk). But filing cabinets are slow — reaching in and searching one takes a long time.

The question is: **how do you design the filing system so writes are fast AND reads are fast?**

This is what databases struggle with every day. We built one approach to solving it, called an **LSM Tree** (Log-Structured Merge Tree). It's the same core idea used inside Google's Bigtable, Facebook's RocksDB, Apache Cassandra, and InfluxDB.

---

## The Core Idea: Write Fast, Clean Up Later

Instead of immediately sorting and organizing every sticky note the moment you write it, you:

1. **Scribble it on a notepad in your hand** (fast, in memory)
2. **When the notepad is full, file it away** (write a sorted file to disk)
3. **Every so often, tidy up the filing cabinet** (merge files together in the background)

Reads look at the notepad first, then the filing cabinet, newest files first.

This is the entire architecture. Everything below is just the details of how each piece works.

---

## Phase 1 — The Core Engine

### Piece 1: The WAL (`wal.py`) — The Safety Diary

**What it is:** WAL stands for Write-Ahead Log. Before we do *anything* with a piece of data, we write it to a diary file on disk first.

**Why it exists:** Your computer can crash at any moment. If the power goes out while your notepad is still in memory, everything you wrote is gone. But if you wrote it in the diary first, you can re-read the diary when you restart and recover everything.

**How it works:**
- Every `put` or `delete` is written as a binary record to a file named `wal-00000001.log`
- Each record has a **CRC32 checksum** — a small number calculated from the record's bytes. When we replay the diary, we recalculate it. If they don't match, the record is corrupt and we discard it.
- After writing, we call `fsync` — this forces the OS to actually flush the bytes to the physical disk, not just hold them in an OS buffer.

**On crash recovery:** When the engine starts up, it reads the latest WAL file from top to bottom and replays every record into memory. You get your data back.

```
WAL file on disk looks like:
[ CRC (4 bytes) | length (4 bytes) | op=PUT (1 byte) | key_length (4 bytes) | key | value ]
[ CRC (4 bytes) | length (4 bytes) | op=PUT (1 byte) | key_length (4 bytes) | key | value ]
[ CRC (4 bytes) | length (4 bytes) | op=DELETE (1 byte) | ... ]
...
```

---

### Piece 2: The Memtable (`memtable.py`) — The Notepad in Memory

**What it is:** A sorted dictionary that lives in RAM. All writes go here first (after the WAL).

**Why sorted?** Because when we eventually write it to disk, we need the keys in alphabetical order. Keeping them sorted at all times means we never have to sort a big batch later.

**The delete trick (Tombstones):** If you delete a key, we don't actually remove it. We store a special marker called a **TOMBSTONE** in its place. Why? Because an older version of that key might exist in a file on disk. We need the tombstone to "shadow" it and say "this key is dead — stop looking."

**Size limit:** The memtable has a size limit (default 4 MB). When it fills up, it gets flushed to disk as an SSTable file (see next piece), and we start a fresh empty memtable.

---

### Piece 3: The SSTable (`sstable.py`) — The Permanent Sorted File

**What it is:** SSTable = Sorted String Table. An immutable file on disk containing key-value pairs sorted alphabetically.

**Immutable** means once written, it is never modified. Ever. If you update a key, you write a new version in the next file. The old one stays as-is until compaction cleans it up.

**File layout (from top to bottom):**

```
┌─────────────────────────────────────────────┐
│ HEADER                                      │
│  • Magic bytes "PLSM" (proves it's our file)│
│  • Number of entries                        │
│  • Where the bloom filter starts            │
├─────────────────────────────────────────────┤
│ DATA BLOCKS                                 │
│  key_length | key | value_length | value    │
│  key_length | key | value_length | value    │
│  ...  (sorted alphabetically)               │
│  (tombstones: value_length = 0xFFFFFFFF)    │
├─────────────────────────────────────────────┤
│ BLOOM FILTER BYTES                          │
│  (explained in Phase 2 below)               │
├─────────────────────────────────────────────┤
│ SPARSE INDEX                                │
│  Every 16th key + its byte offset in file   │
│  (so we can jump close to any key fast)     │
├─────────────────────────────────────────────┤
│ FOOTER                                      │
│  • Where the index starts                   │
│  • CRC32 of the entire file                 │
│  • Magic bytes "PLSM" again                 │
└─────────────────────────────────────────────┘
```

**How lookup works:**
1. Check if key is outside the file's min/max range → skip the whole file instantly
2. Binary search the sparse index to find the right "neighborhood"
3. Linear scan through just that neighborhood to find the exact key

This means we never scan the whole file. A 1,000,000-key file might only need ~62,500 entries to check in the worst case (using index to skip ~94% of the file).

---

### Piece 4: The Storage Engine (`engine.py`) — The Boss

**What it is:** The top-level orchestrator. This is the thing you actually use. It wires all the other pieces together.

**Write path** (`engine.put("user:1", {"name": "Arnav"})`):
```
1. Serialize value with msgpack (compact binary format)
2. Append to WAL file (crash safety)
3. Insert into Memtable (fast in-memory write)
4. If memtable is full → flush to disk as SSTable, delete WAL, start fresh
```

**Read path** (`engine.get("user:1")`):
```
1. Check Memtable first (newest data, O(log n))
2. If found a TOMBSTONE → return None (key is deleted)
3. If not in memtable → check L0 SSTables, newest file first
4. If not in L0 → check L1 SSTables, and so on
5. If not found anywhere → return None
```

**Why newest-first?** Because the same key can exist in multiple files. We always want the most recent version. The newest file wins.

**Levels (L0, L1, L2...):** Files are organized into levels. When the memtable flushes, the file lands in L0. As L0 fills up, files get merged and moved to L1. L1 merges into L2. Each level is roughly 10x larger than the previous. This keeps reads fast because you rarely have to search far down.

---

## Phase 2 — Production Features

### Piece 5: The Bloom Filter (`bloom.py`) — The "Probably Not Here" Trick

**The problem it solves:** Before Phase 2, to find a key we had to open and search every SSTable file on disk. If you have 100 files and your key isn't there, you've wasted 100 disk reads for nothing.

**What a Bloom filter is:** A tiny bit array (a row of light switches, all starting OFF). When you store a key, you flip a few specific switches ON using hash functions. When you look up a key, you check those same switches. If ANY switch is OFF, the key is **definitely not** in this file — skip it. If all switches are ON, the key is **probably** in this file.

It can have false positives (says "probably yes" when actually no) but **never false negatives** (never says "no" when the answer is yes). We target a 1% false positive rate.

**How it's stored:** The bloom filter is baked into every SSTable file at write time, and loaded into memory when the file is opened. A key lookup that would have hit disk now gets short-circuited in microseconds.

---

### Piece 6: Compaction (`compaction.py`) — The Background Cleanup Crew

**The problem it solves:** L0 accumulates files over time. If you have 50 L0 files, every read has to check all 50. Performance degrades.

**What compaction does:** A background thread wakes up when there are 4+ L0 files. It:

1. Takes all L0 files and the L1 files whose key ranges overlap
2. Does a **k-way merge** — like merging 4 sorted decks of cards into one sorted deck
3. For duplicate keys, the newest version wins; older duplicates are thrown away
4. For tombstones, drops them **only if** there's no older version hiding in a deeper level (otherwise that old version would reappear like a ghost)
5. Writes the merged result as new L1 file(s), split at ~32 MB each
6. Atomically swaps out the old files for the new ones
7. Deletes the old files from disk

**The result:** Fewer files, no duplicates, better read performance.

**Thread safety:** The engine uses a lock to protect the file list. But reads don't hold the lock while scanning disk — they just take a quick snapshot of "which files exist right now" and then go read without blocking writers.

---

### Piece 7: The REST API (`server.py`) — The Waiter

**What it is:** A thin FastAPI web server that wraps the storage engine and exposes it over HTTP. The engine itself has zero knowledge of HTTP — it's just a Python library. The server is just a translator.

**Endpoints:**

| What you call | What happens |
|---|---|
| `PUT /keys/mykey` with `{"value": ...}` | `engine.put("mykey", ...)` |
| `GET /keys/mykey` | `engine.get("mykey")` |
| `DELETE /keys/mykey` | `engine.delete("mykey")` |
| `GET /scan?start=a&end=z` | `engine.scan("a", "z")` |
| `GET /stats` | Returns memtable size, SSTable counts per level |

**Config via environment variables:**
- `PYLSM_DATA_DIR` — where to store data files (default: `./data`)
- `PYLSM_MEMTABLE_MB` — memtable flush threshold in MB (default: `4`)
- `PYLSM_COMPACTION` — enable background compaction thread (default: `true`)

---

## How the Files Are Organized on Disk

When you run the engine, it creates this structure under `./data/`:

```
data/
├── wal/
│   └── wal-00000003.log       ← active write-ahead log (current memtable)
├── L0/
│   ├── 0000000001.sst         ← first flushed SSTable
│   └── 0000000002.sst         ← second flushed SSTable
├── L1/
│   └── 0000000005.sst         ← result of compacting L0 files 1+2
├── L2/
│   └── (empty until L1 fills up)
...
```

The sequence numbers are global and always increasing — they tell you which files are newer. Higher number = written later.

---

## What Happens When the Computer Crashes Mid-Write?

1. You call `engine.put("key", "value")`
2. The WAL writes the record and calls `fsync` ✓ (safely on disk)
3. Computer crashes before the memtable is updated
4. On restart: engine reads the WAL, sees the record, replays it into a fresh memtable
5. Your write is not lost

If the crash happened *during* the WAL write itself (partial record), the CRC check catches the corruption. That record is silently discarded. The client never got a success response anyway, so discarding is correct.

---

## Summary: The Data Journey

```
Your code calls engine.put("user:1", data)
         │
         ▼
    [WAL on disk]  ← safety first, fsync'd
         │
         ▼
    [Memtable]  ← sorted dict in RAM
         │
    (when full)
         │
         ▼
    [L0 SSTable on disk]  ← immutable sorted file
         │
    (when 4 L0 files exist)
         │
         ▼
    [Compaction thread merges L0 → L1]
         │
         ▼
    [L1 SSTable on disk]  ← fewer, larger, sorted files
```

Reading goes the exact reverse: memtable → L0 (newest first) → L1 → L2 → ...
Each level uses bloom filters to skip files that definitely don't have the key.

---

## The Tech Stack

| Library | What we use it for |
|---|---|
| `sortedcontainers` | The sorted dictionary backing the memtable |
| `msgpack` | Compact binary serialization of values (like JSON but smaller) |
| `bitarray` | Memory-efficient bit array for the bloom filter |
| `fastapi` + `uvicorn` | The HTTP REST API layer |
| `struct` | Reading/writing binary file formats (WAL records, SSTable layout) |
| `zlib` | CRC32 checksums for data integrity |
| `threading` | Background compaction thread |
| `heapq` | k-way merge during compaction |
