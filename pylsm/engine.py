"""
StorageEngine — top-level orchestrator for PyLSM.

Write path:
    put(key, value)
        → msgpack-encode value
        → WAL append (fsync)
        → Memtable insert
        → if memtable full → flush to L0 SSTable, reset WAL + memtable
        → trigger compaction check

Read path (newest to oldest):
    get(key)
        → Memtable (O(log n))
        → L0 SSTables newest-first  (bloom filter check skips non-members)
        → L1+ SSTables              (bloom filter check + sparse index binary search)

Crash recovery:
    On __init__, replay the active WAL (if any) into a fresh memtable before
    accepting new operations.

Thread safety:
    A threading.Lock protects the SSTable manifest list and the sequence counter.
    Reads snapshot the reader list before searching — they do not hold the lock
    during disk I/O.  The compaction background thread uses the same lock.
"""

from __future__ import annotations

import logging
import threading
from pathlib import Path
from typing import Any, Iterator

import msgpack

from pylsm.memtable import TOMBSTONE, Memtable
from pylsm.sstable import SSTableReader, SSTableWriter, scan_level_dir
from pylsm.wal import DELETE, PUT, WALReader, WALWriter, wal_path

logger = logging.getLogger(__name__)

_MB = 1024 * 1024
_MAX_LEVELS = 7


class StorageEngine:
    def __init__(
        self,
        data_dir: str = "./data",
        memtable_size_mb: int = 4,
        enable_compaction: bool = True,
        l0_compaction_threshold: int = 4,
    ) -> None:
        self._data_dir = Path(data_dir)
        self._threshold_bytes = memtable_size_mb * _MB
        self._lock = threading.Lock()

        # Directory layout
        (self._data_dir / "wal").mkdir(parents=True, exist_ok=True)
        for lvl in range(_MAX_LEVELS):
            (self._data_dir / f"L{lvl}").mkdir(parents=True, exist_ok=True)

        # Sequence counter — shared by WAL files and SSTable files; always modified under lock
        self._seq = self._recover_sequence()

        # Crash recovery: replay WAL → fresh memtable
        self._memtable = Memtable()
        self._wal_seq = self._seq
        active_wal = wal_path(self._data_dir / "wal", self._wal_seq)
        self._replay_wal(active_wal)

        self._wal_writer = WALWriter(active_wal)

        # SSTable readers for all levels (oldest→newest within each level)
        self._readers: list[list[SSTableReader]] = [[] for _ in range(_MAX_LEVELS)]
        self._load_sstables()

        # Compaction thread — created always so compact_now() works; started only if enabled
        from pylsm.compaction import CompactionThread
        self._compaction_thread = CompactionThread(
            self, l0_compaction_threshold=l0_compaction_threshold
        )
        if enable_compaction:
            self._compaction_thread.start()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def put(self, key: str, value: Any) -> None:
        """Write or overwrite a key. Value can be any msgpack-serialisable object."""
        raw = msgpack.packb(value, use_bin_type=True)
        self._wal_writer.append(PUT, key.encode(), raw)
        self._memtable.put(key, raw)
        if self._memtable.is_full(self._threshold_bytes):
            self._flush_memtable()

    def get(self, key: str) -> Any | None:
        """Return the most recent value for key, or None if not found / deleted."""
        # 1. Memtable
        result = self._memtable.get(key)
        if result is TOMBSTONE:
            return None
        if result is not None:
            return msgpack.unpackb(result, raw=False)

        # 2. SSTables — snapshot reader lists under lock, then search without lock
        with self._lock:
            readers_snapshot = [list(lvl) for lvl in self._readers]

        for level_readers in readers_snapshot:
            for reader in reversed(level_readers):   # newest first
                # Bloom filter short-circuit: definitely not in this file
                if reader.bloom is not None and not reader.bloom.might_contain(key):
                    continue
                result = reader.get(key)
                if result is TOMBSTONE:
                    return None
                if result is not None:
                    return msgpack.unpackb(result, raw=False)

        return None

    def delete(self, key: str) -> None:
        """Tombstone a key. Subsequent get() calls will return None."""
        self._wal_writer.append(DELETE, key.encode(), b"")
        self._memtable.delete(key)

    def scan(
        self, start: str, end: str, include_end: bool = False
    ) -> Iterator[tuple[str, Any]]:
        """
        Yield (key, value) pairs where start <= key < end.
        Pass include_end=True for an inclusive end boundary.
        Merges memtable and all SSTable levels; newest value per key wins.
        Tombstoned keys are excluded from output.
        """
        seen: dict[str, Any] = {}

        for key, value in self._memtable.scan(start, end, include_end):
            seen[key] = value

        with self._lock:
            readers_snapshot = [list(lvl) for lvl in self._readers]

        for level_readers in reversed(readers_snapshot):
            for reader in level_readers:
                for key, value in reader.scan(start, end, include_end):
                    if key not in seen:
                        seen[key] = value

        for key in sorted(seen):
            value = seen[key]
            if value is not TOMBSTONE:
                yield key, msgpack.unpackb(value, raw=False)

    def compact_now(self) -> None:
        """Run L0→L1 compaction synchronously. Useful for tests and tooling."""
        if self._compaction_thread is not None:
            self._compaction_thread.compact_l0_to_l1()

    def close(self) -> None:
        """Stop compaction, flush the memtable, and close all file handles."""
        ct = self._compaction_thread
        if ct is not None and ct.is_alive():
            ct.stop()
        if self._memtable.size_bytes > 0:
            self._flush_memtable()
        self._wal_writer.close()
        if ct is not None and ct.is_alive():
            ct.join(timeout=5.0)

    def stats(self) -> dict:
        """Return a snapshot of engine internals (used by REST API and benchmarks)."""
        with self._lock:
            sstable_counts = [len(lvl) for lvl in self._readers]
        return {
            "memtable_size_bytes": self._memtable.size_bytes,
            "memtable_entries": len(self._memtable),
            "sstable_counts_by_level": sstable_counts,
            "total_sstables": sum(sstable_counts),
        }

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    # ------------------------------------------------------------------
    # Internal: startup helpers
    # ------------------------------------------------------------------

    def _recover_sequence(self) -> int:
        """Return the highest sequence number seen across WAL and SSTable files."""
        max_seq = 0
        wal_dir = self._data_dir / "wal"
        for p in wal_dir.glob("wal-*.log"):
            seq = int(p.stem.split("-")[1])
            max_seq = max(max_seq, seq)
        for lvl in range(_MAX_LEVELS):
            for p in (self._data_dir / f"L{lvl}").glob("*.sst"):
                seq = int(p.stem)
                max_seq = max(max_seq, seq)
        return max_seq

    def _replay_wal(self, wal_file: Path) -> None:
        reader = WALReader(wal_file)
        count = 0
        for record in reader.replay():
            key = record.key.decode()
            if record.op_type == PUT:
                self._memtable.put(key, record.value)
            elif record.op_type == DELETE:
                self._memtable.delete(key)
            count += 1
        if count:
            logger.info("WAL recovery: replayed %d records from %s", count, wal_file)

    def _load_sstables(self) -> None:
        with self._lock:
            for lvl in range(_MAX_LEVELS):
                metas = scan_level_dir(self._data_dir, lvl)
                self._readers[lvl] = [SSTableReader(m.path) for m in metas]

    # ------------------------------------------------------------------
    # Internal: flush
    # ------------------------------------------------------------------

    def _flush_memtable(self) -> None:
        """Write the memtable to a new L0 SSTable, then reset WAL and memtable."""
        with self._lock:
            self._seq += 1
            seq = self._seq

        logger.info(
            "Flushing memtable (%d bytes, %d entries) → L0 seq=%d",
            self._memtable.size_bytes,
            len(self._memtable),
            seq,
        )

        meta = SSTableWriter.write(
            data_dir=self._data_dir,
            level=0,
            seq=seq,
            entries=self._memtable.flush_entries(),
        )
        logger.info("Flushed SSTable: %s (%d entries)", meta.path.name, meta.entry_count)

        new_reader = SSTableReader(meta.path)
        with self._lock:
            self._readers[0].append(new_reader)

        # Rotate WAL: delete old, open new
        old_wal = wal_path(self._data_dir / "wal", self._wal_seq)
        self._wal_writer.close()
        if old_wal.exists():
            old_wal.unlink()

        self._wal_seq = seq
        new_wal = wal_path(self._data_dir / "wal", self._wal_seq)
        self._wal_writer = WALWriter(new_wal)

        self._memtable = Memtable()

        # Signal compaction thread to check L0 count (only if thread is running)
        ct = self._compaction_thread
        if ct is not None and ct.is_alive():
            ct.trigger()
