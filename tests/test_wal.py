"""Tests for pylsm/wal.py"""

import struct
import zlib
from pathlib import Path

import pytest

from pylsm.wal import (
    DELETE,
    PUT,
    WALReader,
    WALWriter,
    wal_path,
    _HEADER_FMT,
    _HEADER_SIZE,
)


@pytest.fixture
def wal_file(tmp_path) -> Path:
    return tmp_path / "wal-00000001.log"


def write_records(path, records):
    """Helper: write a list of (op, key_bytes, value_bytes) to a WAL file."""
    with WALWriter(path) as w:
        for op, key, value in records:
            w.append(op, key, value)


# ------------------------------------------------------------------
# Round-trip
# ------------------------------------------------------------------

def test_roundtrip_put(wal_file):
    write_records(wal_file, [(PUT, b"hello", b"world")])
    records = list(WALReader(wal_file).replay())
    assert len(records) == 1
    assert records[0].op_type == PUT
    assert records[0].key == b"hello"
    assert records[0].value == b"world"


def test_roundtrip_delete(wal_file):
    write_records(wal_file, [(DELETE, b"gone", b"")])
    records = list(WALReader(wal_file).replay())
    assert len(records) == 1
    assert records[0].op_type == DELETE
    assert records[0].key == b"gone"
    assert records[0].value == b""


def test_roundtrip_many_records(wal_file):
    batch = [(PUT, f"key:{i}".encode(), f"val:{i}".encode()) for i in range(200)]
    write_records(wal_file, batch)
    records = list(WALReader(wal_file).replay())
    assert len(records) == 200
    for i, rec in enumerate(records):
        assert rec.key == f"key:{i}".encode()
        assert rec.value == f"val:{i}".encode()


def test_roundtrip_empty_value(wal_file):
    write_records(wal_file, [(PUT, b"k", b"")])
    records = list(WALReader(wal_file).replay())
    assert records[0].value == b""


def test_roundtrip_missing_file(tmp_path):
    """Replaying a non-existent WAL file yields no records (not an error)."""
    records = list(WALReader(tmp_path / "nonexistent.log").replay())
    assert records == []


# ------------------------------------------------------------------
# Partial / corrupt tail — must discard gracefully
# ------------------------------------------------------------------

def test_partial_header_at_tail(wal_file):
    """Truncate the file mid-header — only prior records should be returned."""
    write_records(wal_file, [
        (PUT, b"before", b"ok"),
        (PUT, b"partial", b"data"),
    ])
    # Truncate: remove all but 2 bytes of the second record's header
    content = wal_file.read_bytes()
    # Find where second record starts: first record header(8) + body
    first_body_len = 1 + 4 + len(b"before") + len(b"ok")   # op+key_len+key+value
    first_record_total = _HEADER_SIZE + first_body_len
    truncated = content[:first_record_total + 2]   # 2 bytes into second header
    wal_file.write_bytes(truncated)

    records = list(WALReader(wal_file).replay())
    assert len(records) == 1
    assert records[0].key == b"before"


def test_partial_body_at_tail(wal_file):
    """Truncate mid-body — prior records intact, partial record discarded."""
    write_records(wal_file, [
        (PUT, b"safe", b"value"),
        (PUT, b"truncated", b"this-will-be-cut"),
    ])
    content = wal_file.read_bytes()
    # Keep everything up to (but not all of) the second record's body
    first_body_len = 1 + 4 + len(b"safe") + len(b"value")
    first_record_total = _HEADER_SIZE + first_body_len
    # Write header of second record but only half the body
    second_header = content[first_record_total : first_record_total + _HEADER_SIZE]
    second_body_len = 1 + 4 + len(b"truncated") + len(b"this-will-be-cut")
    partial_body = content[
        first_record_total + _HEADER_SIZE :
        first_record_total + _HEADER_SIZE + second_body_len // 2
    ]
    wal_file.write_bytes(content[:first_record_total] + second_header + partial_body)

    records = list(WALReader(wal_file).replay())
    assert len(records) == 1
    assert records[0].key == b"safe"


def test_crc_corruption_skips_record(wal_file):
    """A CRC mismatch in the middle should skip that record and continue."""
    write_records(wal_file, [
        (PUT, b"good1", b"v1"),
        (PUT, b"bad",   b"corrupted"),
        (PUT, b"good2", b"v2"),
    ])
    content = bytearray(wal_file.read_bytes())

    # Locate and corrupt the CRC of the second record
    first_body_len = 1 + 4 + len(b"good1") + len(b"v1")
    second_start = _HEADER_SIZE + first_body_len
    # Flip the first byte of the CRC in the second record
    content[second_start] ^= 0xFF
    wal_file.write_bytes(bytes(content))

    records = list(WALReader(wal_file).replay())
    # The bad record is skipped; good records on either side are present
    keys = [r.key for r in records]
    assert b"good1" in keys
    assert b"bad" not in keys
    assert b"good2" in keys
