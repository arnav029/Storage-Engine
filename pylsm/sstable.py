"""
SSTable — immutable on-disk sorted file.

Binary file layout:
    [ Header       ]  MAGIC (4B) | VERSION (1B) | entry_count (4B) | bloom_offset (8B)
    [ Data Blocks  ]  key_len (4B) | key | value_len (4B) | value   (repeated, sorted)
    [ Bloom Bytes  ]  BloomFilter.to_bytes()  (at position bloom_offset)
    [ Index Block  ]  index_entry_count (4B) | [key_len (4B) | key | offset (8B)] * N
    [ Footer       ]  index_offset (8B) | file_crc32 (4B) | MAGIC (4B)

Tombstones:  value_len = 0xFFFFFFFF  (no value bytes follow)
Bloom filter: written at bloom_offset; Phase 1 files have bloom_offset == index_offset
              (zero bloom bytes → backward compatible).
Sparse index: every INDEX_STRIDE-th key
Values are raw bytes (msgpack-encoded by the engine; SSTable is format-agnostic)

File naming: {data_dir}/L{level}/{seq:010d}.sst
"""

from __future__ import annotations

import bisect
import logging
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

from pylsm.bloom import BloomFilter
from pylsm.memtable import TOMBSTONE

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------
# Constants
# ------------------------------------------------------------------

MAGIC = b"\x50\x4C\x53\x4D"   # "PLSM"
VERSION = 1
TOMBSTONE_SENTINEL = 0xFFFFFFFF
INDEX_STRIDE = 16              # one sparse index entry per N data entries

# struct formats
_HDR_FMT = ">4sBIQ"           # MAGIC(4) VERSION(1) entry_count(4) bloom_offset(8)
_HDR_SIZE = struct.calcsize(_HDR_FMT)   # 17

_FOOTER_FMT = ">QI4s"         # index_offset(8) file_crc32(4) MAGIC(4)
_FOOTER_SIZE = struct.calcsize(_FOOTER_FMT)  # 16

_U32 = ">I"   # unsigned 32-bit big-endian
_U64 = ">Q"   # unsigned 64-bit big-endian


# ------------------------------------------------------------------
# Metadata
# ------------------------------------------------------------------

@dataclass
class SSTableMeta:
    path: Path
    level: int
    seq: int
    min_key: str
    max_key: str
    entry_count: int


# ------------------------------------------------------------------
# Writer
# ------------------------------------------------------------------

class SSTableWriter:
    """
    Writes a sorted stream of (key, value | TOMBSTONE) entries to an SSTable file.
    Builds a bloom filter during the write pass and embeds it in the file.
    """

    @staticmethod
    def write(
        data_dir: Path,
        level: int,
        seq: int,
        entries: Iterator[tuple[str, bytes | object]],
    ) -> SSTableMeta:
        level_dir = data_dir / f"L{level}"
        level_dir.mkdir(parents=True, exist_ok=True)
        path = level_dir / f"{seq:010d}.sst"

        # Materialise the iterator so we know the count for the bloom filter.
        entry_list = list(entries)
        entry_count = len(entry_list)

        bloom = BloomFilter(entry_count) if entry_count > 0 else None

        buf = bytearray()
        sparse_index: list[tuple[str, int]] = []
        min_key: str | None = None
        max_key: str | None = None

        # Header placeholder (bloom_offset filled in later)
        buf += struct.pack(_HDR_FMT, MAGIC, VERSION, 0, 0)

        for i, (key, value) in enumerate(entry_list):
            if min_key is None:
                min_key = key
            max_key = key

            if i % INDEX_STRIDE == 0:
                sparse_index.append((key, len(buf)))

            if bloom is not None:
                bloom.add(key)

            key_bytes = key.encode()
            buf += struct.pack(_U32, len(key_bytes))
            buf += key_bytes

            if value is TOMBSTONE:
                buf += struct.pack(_U32, TOMBSTONE_SENTINEL)
            else:
                buf += struct.pack(_U32, len(value))
                buf += value

        # Bloom filter bytes (empty-file case: no bloom written)
        bloom_offset = len(buf)
        if bloom is not None:
            buf += bloom.to_bytes()

        # Index block
        index_offset = len(buf)
        buf += struct.pack(_U32, len(sparse_index))
        for idx_key, idx_off in sparse_index:
            idx_key_bytes = idx_key.encode()
            buf += struct.pack(_U32, len(idx_key_bytes))
            buf += idx_key_bytes
            buf += struct.pack(_U64, idx_off)

        # Patch header with real values before CRC
        patched_header = struct.pack(_HDR_FMT, MAGIC, VERSION, entry_count, bloom_offset)
        buf[:_HDR_SIZE] = patched_header

        # Footer
        file_crc = zlib.crc32(buf) & 0xFFFFFFFF
        buf += struct.pack(_FOOTER_FMT, index_offset, file_crc, MAGIC)

        path.write_bytes(bytes(buf))

        return SSTableMeta(
            path=path,
            level=level,
            seq=seq,
            min_key=min_key or "",
            max_key=max_key or "",
            entry_count=entry_count,
        )


# ------------------------------------------------------------------
# Reader
# ------------------------------------------------------------------

class SSTableReader:
    """
    Reads a single SSTable file.  Loads the sparse index and bloom filter on open;
    data blocks are read on demand via binary search through the sparse index.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        self._data = path.read_bytes()
        self._index: list[tuple[str, int]] = []
        self.bloom: BloomFilter | None = None
        self.min_key: str = ""
        self.max_key: str = ""
        self.entry_count: int = 0
        self._index_offset: int = 0
        self._data_end: int = 0   # end of data blocks == bloom_offset
        self._load()

    def _load(self) -> None:
        data = self._data

        if len(data) < _FOOTER_SIZE:
            raise ValueError(f"SSTable {self._path} is too small to contain a valid footer")

        footer_bytes = data[-_FOOTER_SIZE:]
        index_offset, stored_crc, magic = struct.unpack(_FOOTER_FMT, footer_bytes)

        if magic != MAGIC:
            raise ValueError(f"SSTable {self._path}: invalid magic in footer")

        computed_crc = zlib.crc32(data[:-_FOOTER_SIZE]) & 0xFFFFFFFF
        if computed_crc != stored_crc:
            raise ValueError(
                f"SSTable {self._path}: CRC mismatch "
                f"(stored={stored_crc:08x}, computed={computed_crc:08x})"
            )

        self._index_offset = index_offset

        # Header
        _, version, entry_count, bloom_offset = struct.unpack(_HDR_FMT, data[:_HDR_SIZE])
        if version != VERSION:
            raise ValueError(f"SSTable {self._path}: unsupported version {version}")
        self.entry_count = entry_count
        self._data_end = bloom_offset   # data blocks end where bloom bytes begin

        # Bloom filter (bloom_offset == index_offset means no bloom bytes — Phase 1 files)
        bloom_bytes = data[bloom_offset:index_offset]
        if bloom_bytes:
            try:
                self.bloom = BloomFilter.from_bytes(bloom_bytes)
            except Exception:
                logger.warning("SSTable %s: failed to load bloom filter", self._path)

        # Sparse index
        pos = index_offset
        (index_entry_count,) = struct.unpack_from(_U32, data, pos)
        pos += 4
        for _ in range(index_entry_count):
            (key_len,) = struct.unpack_from(_U32, data, pos);  pos += 4
            key = data[pos : pos + key_len].decode();           pos += key_len
            (offset,) = struct.unpack_from(_U64, data, pos);   pos += 8
            self._index.append((key, offset))

        if self._index:
            self.min_key = self._index[0][0]
            self.max_key = self._last_key()

    def _last_key(self) -> str:
        """Scan from the last index entry forward to find the final key."""
        if not self._index:
            return ""
        _, start_offset = self._index[-1]
        pos = start_offset
        data = self._data
        last_key = self._index[-1][0]
        while pos < self._data_end:
            (key_len,) = struct.unpack_from(_U32, data, pos);   pos += 4
            if pos + key_len > self._data_end:
                break
            last_key = data[pos : pos + key_len].decode();      pos += key_len
            (value_len,) = struct.unpack_from(_U32, data, pos); pos += 4
            if value_len != TOMBSTONE_SENTINEL:
                pos += value_len
        return last_key

    # ------------------------------------------------------------------
    # Public read interface
    # ------------------------------------------------------------------

    def get(self, key: str) -> bytes | object | None:
        """
        Look up key using the sparse index + linear scan within the located block.
        Returns:
          bytes      — live value
          TOMBSTONE  — key was deleted
          None       — key not present in this file
        """
        if not self._index:
            return None
        if key < self.min_key or key > self.max_key:
            return None

        idx_keys = [k for k, _ in self._index]
        block_idx = bisect.bisect_right(idx_keys, key) - 1
        if block_idx < 0:
            block_idx = 0

        if block_idx + 1 < len(self._index):
            end_offset = self._index[block_idx + 1][1]
        else:
            end_offset = self._data_end

        pos = self._index[block_idx][1]
        data = self._data

        while pos < end_offset:
            (key_len,) = struct.unpack_from(_U32, data, pos);  pos += 4
            entry_key = data[pos : pos + key_len].decode();    pos += key_len
            (value_len,) = struct.unpack_from(_U32, data, pos); pos += 4

            if entry_key == key:
                if value_len == TOMBSTONE_SENTINEL:
                    return TOMBSTONE
                return data[pos : pos + value_len]

            if entry_key > key:
                break

            if value_len != TOMBSTONE_SENTINEL:
                pos += value_len

        return None

    def scan(
        self, start: str, end: str, include_end: bool = False
    ) -> Iterator[tuple[str, bytes | object]]:
        """
        Yield (key, value) pairs where start <= key < end (or <= end if include_end).
        Values may be TOMBSTONE.
        """
        if not self._index:
            return

        idx_keys = [k for k, _ in self._index]
        block_idx = max(bisect.bisect_right(idx_keys, start) - 1, 0)

        pos = self._index[block_idx][1]
        data = self._data

        while pos < self._data_end:
            (key_len,) = struct.unpack_from(_U32, data, pos);  pos += 4
            entry_key = data[pos : pos + key_len].decode();    pos += key_len
            (value_len,) = struct.unpack_from(_U32, data, pos); pos += 4

            if entry_key < start:
                if value_len != TOMBSTONE_SENTINEL:
                    pos += value_len
                continue

            past_end = entry_key > end if include_end else entry_key >= end
            if past_end:
                break

            if value_len == TOMBSTONE_SENTINEL:
                yield entry_key, TOMBSTONE
            else:
                yield entry_key, data[pos : pos + value_len]
                pos += value_len


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------

def scan_level_dir(data_dir: Path, level: int) -> list[SSTableMeta]:
    """
    Return SSTableMeta for all .sst files in a level directory, sorted by sequence
    number ascending (oldest first).
    """
    level_dir = data_dir / f"L{level}"
    if not level_dir.exists():
        return []
    metas = []
    for sst_path in sorted(level_dir.glob("*.sst")):
        seq = int(sst_path.stem)
        reader = SSTableReader(sst_path)
        metas.append(
            SSTableMeta(
                path=sst_path,
                level=level,
                seq=seq,
                min_key=reader.min_key,
                max_key=reader.max_key,
                entry_count=reader.entry_count,
            )
        )
    return metas
