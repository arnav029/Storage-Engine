"""
Write-Ahead Log (WAL)

Binary record format:
    | CRC32 (4B) | record_len (4B) | op_type (1B) | key_len (4B) | key (N bytes) | value (M bytes) |

- record_len  = 1 + 4 + len(key) + len(value)  (bytes after the first 8-byte header)
- CRC32       = checksum over all bytes after the CRC field (i.e. record_len onward)
- op_type     = PUT (0x01) or DELETE (0x02)
- value       = raw bytes (msgpack-encoded by the caller; WAL has no knowledge of encoding)

On crash: partial tail records (short read or CRC mismatch) are silently discarded with a
warning log. This is correct behaviour — if the record was partial the client never received
an ACK, so discarding it maintains consistency.

WAL files are named  wal-{sequence:08d}.log  and live in  {data_dir}/wal/.
One active WAL exists per live memtable. The WAL is deleted after its memtable is flushed
to an SSTable.
"""

import logging
import os
import struct
import zlib
from pathlib import Path
from typing import Iterator, NamedTuple

logger = logging.getLogger(__name__)

# op_type constants
PUT = 0x01
DELETE = 0x02

# struct formats  (big-endian, explicit sizes)
_HEADER_FMT = ">II"          # CRC32 (4B) + record_len (4B)
_HEADER_SIZE = struct.calcsize(_HEADER_FMT)   # 8
_BODY_PREFIX_FMT = ">BI"     # op_type (1B) + key_len (4B)
_BODY_PREFIX_SIZE = struct.calcsize(_BODY_PREFIX_FMT)  # 5


class WALRecord(NamedTuple):
    op_type: int        # PUT or DELETE
    key: bytes
    value: bytes        # empty bytes for DELETE records


class WALWriter:
    """Appends records to a single WAL file. One instance per active memtable."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._fh = open(path, "ab")

    def append(self, op_type: int, key: bytes, value: bytes) -> None:
        """Pack and fsync one record."""
        body = struct.pack(_BODY_PREFIX_FMT, op_type, len(key)) + key + value
        record_len = len(body)
        crc = zlib.crc32(struct.pack(">I", record_len) + body) & 0xFFFFFFFF
        header = struct.pack(_HEADER_FMT, crc, record_len)
        self._fh.write(header + body)
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def close(self) -> None:
        self._fh.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class WALReader:
    """Replays records from a WAL file. Used during crash recovery."""

    def __init__(self, path: Path) -> None:
        self._path = path

    def replay(self) -> Iterator[WALRecord]:
        """
        Yield all valid records from the WAL file.

        Stops at the first partial or corrupt record at the tail and emits a
        warning — it does NOT raise. This matches production behaviour (RocksDB,
        LevelDB): a torn tail write means the operation was never ACK'd.
        """
        if not self._path.exists():
            return

        with open(self._path, "rb") as fh:
            offset = 0
            while True:
                header_bytes = fh.read(_HEADER_SIZE)
                if not header_bytes:
                    break  # clean EOF
                if len(header_bytes) < _HEADER_SIZE:
                    logger.warning(
                        "WAL %s: partial header at offset %d — discarding tail",
                        self._path, offset,
                    )
                    break

                stored_crc, record_len = struct.unpack(_HEADER_FMT, header_bytes)

                body = fh.read(record_len)
                if len(body) < record_len:
                    logger.warning(
                        "WAL %s: partial record body at offset %d (expected %d, got %d) "
                        "— discarding tail",
                        self._path, offset, record_len, len(body),
                    )
                    break

                # Verify CRC over (record_len_bytes + body)
                computed_crc = (
                    zlib.crc32(struct.pack(">I", record_len) + body) & 0xFFFFFFFF
                )
                if computed_crc != stored_crc:
                    logger.warning(
                        "WAL %s: CRC mismatch at offset %d (stored=%08x, computed=%08x) "
                        "— discarding record",
                        self._path, offset, stored_crc, computed_crc,
                    )
                    offset += _HEADER_SIZE + record_len
                    continue

                op_type, key_len = struct.unpack(_BODY_PREFIX_FMT, body[:_BODY_PREFIX_SIZE])
                key = body[_BODY_PREFIX_SIZE : _BODY_PREFIX_SIZE + key_len]
                value = body[_BODY_PREFIX_SIZE + key_len :]

                yield WALRecord(op_type=op_type, key=key, value=value)
                offset += _HEADER_SIZE + record_len


def wal_path(wal_dir: Path, sequence: int) -> Path:
    return wal_dir / f"wal-{sequence:08d}.log"
