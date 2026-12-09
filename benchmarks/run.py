"""
Benchmark suite: PyLSM vs sqlite3 (WAL mode) vs dict.

Workloads (matches PRD Section 6):
  1. Sequential write
  2. Random write
  3. Sequential read (warm — all keys in memtable/cache)
  4. Random read (cold — keys spread across SSTables)
  5. Mixed 50% read / 50% write
  6. Range scan (10-key windows)
  7. Overwrite (update all keys repeatedly)
  8. Delete-heavy (delete 50% of key space)

Usage:
    python benchmarks/run.py --ops 100000 --output results.txt
"""

from __future__ import annotations

import argparse
import random
import sqlite3
import tempfile
import time
from pathlib import Path

from pylsm.engine import StorageEngine

try:
    from tabulate import tabulate
    _HAS_TABULATE = True
except ImportError:
    _HAS_TABULATE = False


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------

class Timer:
    def __init__(self) -> None:
        self._start = 0.0
        self.elapsed_ms = 0.0

    def __enter__(self):
        self._start = time.perf_counter()
        return self

    def __exit__(self, *_):
        self.elapsed_ms = (time.perf_counter() - self._start) * 1000


def _throughput(ops: int, elapsed_ms: float) -> float:
    return ops / (elapsed_ms / 1000) if elapsed_ms > 0 else float("inf")


# ------------------------------------------------------------------
# Backend wrappers
# ------------------------------------------------------------------

class PyLSMBackend:
    name = "PyLSM"

    def __init__(self, data_dir: str) -> None:
        self._engine = StorageEngine(
            data_dir=data_dir,
            memtable_size_mb=16,
            enable_compaction=False,
        )

    def put(self, key: str, value: str) -> None:
        self._engine.put(key, value)

    def get(self, key: str) -> str | None:
        return self._engine.get(key)

    def delete(self, key: str) -> None:
        self._engine.delete(key)

    def scan(self, start: str, end: str) -> list:
        return list(self._engine.scan(start, end))

    def close(self) -> None:
        self._engine.close()


class SQLiteBackend:
    name = "sqlite3 (WAL)"

    def __init__(self, db_path: str) -> None:
        self._conn = sqlite3.connect(db_path)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT)")
        self._conn.commit()

    def put(self, key: str, value: str) -> None:
        self._conn.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", (key, value))
        self._conn.commit()

    def get(self, key: str) -> str | None:
        row = self._conn.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        return row[0] if row else None

    def delete(self, key: str) -> None:
        self._conn.execute("DELETE FROM kv WHERE key=?", (key,))
        self._conn.commit()

    def scan(self, start: str, end: str) -> list:
        return self._conn.execute(
            "SELECT key, value FROM kv WHERE key >= ? AND key < ? ORDER BY key",
            (start, end),
        ).fetchall()

    def close(self) -> None:
        self._conn.close()


class DictBackend:
    name = "dict (in-memory)"

    def __init__(self) -> None:
        self._store: dict[str, str] = {}

    def put(self, key: str, value: str) -> None:
        self._store[key] = value

    def get(self, key: str) -> str | None:
        return self._store.get(key)

    def delete(self, key: str) -> None:
        self._store.pop(key, None)

    def scan(self, start: str, end: str) -> list:
        return [(k, v) for k, v in sorted(self._store.items()) if start <= k < end]

    def close(self) -> None:
        pass


# ------------------------------------------------------------------
# Workloads
# ------------------------------------------------------------------

def workload_sequential_write(backend, ops: int) -> float:
    with Timer() as t:
        for i in range(ops):
            backend.put(f"key:{i:010d}", f"value:{i}")
    return t.elapsed_ms


def workload_random_write(backend, ops: int) -> float:
    keys = [f"rkey:{random.randint(0, ops * 10):012d}" for _ in range(ops)]
    with Timer() as t:
        for k in keys:
            backend.put(k, "val")
    return t.elapsed_ms


def workload_sequential_read(backend, ops: int) -> float:
    for i in range(ops):
        backend.put(f"sread:{i:010d}", f"v{i}")
    with Timer() as t:
        for i in range(ops):
            backend.get(f"sread:{i:010d}")
    return t.elapsed_ms


def workload_random_read(backend, ops: int) -> float:
    for i in range(ops):
        backend.put(f"rread:{i:010d}", f"v{i}")
    keys = [f"rread:{random.randint(0, ops - 1):010d}" for _ in range(ops)]
    with Timer() as t:
        for k in keys:
            backend.get(k)
    return t.elapsed_ms


def workload_mixed_rw(backend, ops: int) -> float:
    for i in range(ops // 2):
        backend.put(f"mix:{i:010d}", "existing")
    with Timer() as t:
        for i in range(ops):
            if i % 2 == 0:
                backend.put(f"mix:{random.randint(0, ops):010d}", "new")
            else:
                backend.get(f"mix:{random.randint(0, ops // 2):010d}")
    return t.elapsed_ms


def workload_range_scan(backend, ops: int) -> float:
    for i in range(ops):
        backend.put(f"scan:{i:010d}", f"v{i}")
    with Timer() as t:
        for i in range(0, ops, 10):
            backend.scan(f"scan:{i:010d}", f"scan:{i + 10:010d}")
    return t.elapsed_ms


def workload_overwrite(backend, ops: int) -> float:
    for i in range(ops):
        backend.put(f"ow:{i:010d}", "original")
    with Timer() as t:
        for i in range(ops):
            backend.put(f"ow:{i:010d}", "updated")
    return t.elapsed_ms


def workload_delete_heavy(backend, ops: int) -> float:
    for i in range(ops):
        backend.put(f"del:{i:010d}", f"v{i}")
    with Timer() as t:
        for i in range(0, ops, 2):
            backend.delete(f"del:{i:010d}")
    return t.elapsed_ms


WORKLOADS = [
    ("1. Sequential write", workload_sequential_write),
    ("2. Random write",     workload_random_write),
    ("3. Sequential read",  workload_sequential_read),
    ("4. Random read",      workload_random_read),
    ("5. Mixed 50/50 R+W",  workload_mixed_rw),
    ("6. Range scan",       workload_range_scan),
    ("7. Overwrite",        workload_overwrite),
    ("8. Delete-heavy",     workload_delete_heavy),
]


# ------------------------------------------------------------------
# Runner
# ------------------------------------------------------------------

def run_workload(wl_fn, ops: int) -> dict[str, str]:
    row: dict[str, str] = {}

    with tempfile.TemporaryDirectory() as td:
        b = DictBackend()
        ms = wl_fn(b, ops)
        b.close()
    row[DictBackend.name] = f"{_throughput(ops, ms):,.0f} ops/s"

    with tempfile.TemporaryDirectory() as td:
        b = PyLSMBackend(td)
        ms = wl_fn(b, ops)
        b.close()
    row[PyLSMBackend.name] = f"{_throughput(ops, ms):,.0f} ops/s"

    with tempfile.TemporaryDirectory() as td:
        b = SQLiteBackend(str(Path(td) / "bench.db"))
        ms = wl_fn(b, ops)
        b.close()
    row[SQLiteBackend.name] = f"{_throughput(ops, ms):,.0f} ops/s"

    return row


def main() -> None:
    parser = argparse.ArgumentParser(description="PyLSM benchmark suite")
    parser.add_argument("--ops", type=int, default=10_000, help="Operations per workload")
    parser.add_argument("--output", type=str, default=None, help="Write results to file")
    args = parser.parse_args()

    print(f"Running {len(WORKLOADS)} workloads × {args.ops:,} ops each\n")

    headers = ["Workload", DictBackend.name, PyLSMBackend.name, SQLiteBackend.name]
    rows = []
    for name, fn in WORKLOADS:
        print(f"  {name}...", end=" ", flush=True)
        result = run_workload(fn, args.ops)
        rows.append([name] + [result[h] for h in headers[1:]])
        print("done")

    if _HAS_TABULATE:
        table = tabulate(rows, headers=headers, tablefmt="github")
    else:
        table = "\t".join(headers) + "\n"
        for r in rows:
            table += "\t".join(str(c) for c in r) + "\n"

    print("\n" + table)

    if args.output:
        Path(args.output).write_text(table)
        print(f"\nResults written to {args.output}")


if __name__ == "__main__":
    main()
