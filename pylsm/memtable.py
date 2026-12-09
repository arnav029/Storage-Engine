"""
Memtable — in-memory sorted write buffer.

Backed by sortedcontainers.SortedDict which provides O(log n) put/get/delete
and O(k) range iteration.

Values are stored as raw bytes (msgpack-encoded by the engine layer). The memtable
itself is encoding-agnostic.

Deleted keys are recorded as TOMBSTONE so that a delete in the memtable correctly
shadows any older version of the same key that may exist in SSTables on disk.

scan() follows Python/LevelDB/RocksDB convention: inclusive start, exclusive end.
Pass include_end=True to make the end boundary inclusive.
"""

from __future__ import annotations

from typing import Iterator

from sortedcontainers import SortedDict

# Sentinel object representing a deleted key.
# Identity comparison (is TOMBSTONE) is intentional — no value can equal this object.
TOMBSTONE = object()


class Memtable:
    def __init__(self) -> None:
        self._data: SortedDict = SortedDict()
        self._size_bytes: int = 0

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------

    def put(self, key: str, raw_value: bytes) -> None:
        """Insert or overwrite a key with a msgpack-encoded value."""
        old = self._data.get(key)
        if old is not None and old is not TOMBSTONE:
            self._size_bytes -= len(key) + len(old)
        elif old is None:
            self._size_bytes += len(key)  # first time we see the key
        # If old is TOMBSTONE we already subtracted key size on delete; add it back
        # but only the value portion since key was already counted
        self._data[key] = raw_value
        self._size_bytes += len(raw_value)

    def delete(self, key: str) -> None:
        """Mark a key as deleted by storing TOMBSTONE."""
        old = self._data.get(key)
        if old is not None and old is not TOMBSTONE:
            # Remove old value size; keep key size (key still occupies a slot)
            self._size_bytes -= len(old)
        elif old is None:
            # Key wasn't present — account for the new key slot
            self._size_bytes += len(key)
        self._data[key] = TOMBSTONE

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------

    def get(self, key: str) -> bytes | object | None:
        """
        Return the stored value for key, or TOMBSTONE if deleted, or None if absent.
        Callers must distinguish TOMBSTONE from None:
          - None  → key not in memtable; check SSTables
          - TOMBSTONE → key was deleted; stop searching
          - bytes → live value
        """
        return self._data.get(key)

    def scan(
        self, start: str, end: str, include_end: bool = False
    ) -> Iterator[tuple[str, bytes | object]]:
        """
        Yield (key, value) pairs where start <= key < end (or <= end if include_end).
        Values may be TOMBSTONE — callers decide how to handle them.
        """
        keys = self._data.irange(start, end, inclusive=(True, include_end))
        for key in keys:
            yield key, self._data[key]

    # ------------------------------------------------------------------
    # Flush / size
    # ------------------------------------------------------------------

    def flush_entries(self) -> Iterator[tuple[str, bytes | object]]:
        """
        Yield all entries in sorted key order for writing to an SSTable.
        Values may be TOMBSTONE.
        """
        for key, value in self._data.items():
            yield key, value

    def is_full(self, threshold_bytes: int) -> bool:
        return self._size_bytes >= threshold_bytes

    @property
    def size_bytes(self) -> int:
        return self._size_bytes

    def __len__(self) -> int:
        return len(self._data)
