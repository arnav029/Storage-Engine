"""Tests for pylsm/sstable.py"""

import pytest

from pylsm.memtable import TOMBSTONE
from pylsm.sstable import SSTableReader, SSTableWriter, _FOOTER_SIZE


def make_entries(n: int, prefix: str = "key") -> list[tuple[str, bytes]]:
    return [(f"{prefix}:{i:06d}", f"value:{i}".encode()) for i in range(n)]


@pytest.fixture
def data_dir(tmp_path):
    return tmp_path


# ------------------------------------------------------------------
# Write + read round-trip
# ------------------------------------------------------------------

def test_write_creates_file(data_dir):
    entries = make_entries(10)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    assert meta.path.exists()
    assert meta.entry_count == 10


def test_read_all_keys(data_dir):
    entries = make_entries(1000)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    for key, value in entries:
        assert reader.get(key) == value


def test_min_max_key(data_dir):
    entries = make_entries(50)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    assert reader.min_key == entries[0][0]
    assert reader.max_key == entries[-1][0]


def test_missing_key_returns_none(data_dir):
    entries = make_entries(100)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    assert reader.get("zzz:not_there") is None
    assert reader.get("aaa:before_min") is None


# ------------------------------------------------------------------
# Tombstones
# ------------------------------------------------------------------

def test_tombstone_written_and_read(data_dir):
    entries = [
        ("alive:key", b"some_value"),
        ("dead:key", TOMBSTONE),
    ]
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    assert reader.get("alive:key") == b"some_value"
    assert reader.get("dead:key") is TOMBSTONE


def test_tombstone_at_boundary(data_dir):
    """Tombstone as first and last entry."""
    entries = [
        ("aaa", TOMBSTONE),
        ("mmm", b"middle"),
        ("zzz", TOMBSTONE),
    ]
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    assert reader.get("aaa") is TOMBSTONE
    assert reader.get("zzz") is TOMBSTONE
    assert reader.get("mmm") == b"middle"


# ------------------------------------------------------------------
# Sparse index binary search
# ------------------------------------------------------------------

def test_key_at_index_boundary(data_dir):
    """Keys that land exactly on a sparse index entry are found correctly."""
    entries = make_entries(64)   # 64 entries → index entries at 0, 16, 32, 48
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    # Keys at positions 0, 16, 32, 48 (the index boundaries)
    for pos in (0, 16, 32, 48):
        key, value = entries[pos]
        assert reader.get(key) == value


def test_key_between_index_entries(data_dir):
    """Keys between sparse index entries are found via linear scan in the block."""
    entries = make_entries(64)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    # Positions 1, 17, 33 sit between index entries
    for pos in (1, 17, 33, 63):
        key, value = entries[pos]
        assert reader.get(key) == value


# ------------------------------------------------------------------
# scan()
# ------------------------------------------------------------------

def test_scan_range(data_dir):
    entries = make_entries(100)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    # key:000010 through key:000019 (exclusive end key:000020)
    result = list(reader.scan("key:000010", "key:000020"))
    assert len(result) == 10
    assert result[0][0] == "key:000010"
    assert result[-1][0] == "key:000019"


def test_scan_include_end(data_dir):
    entries = [("a", b"1"), ("b", b"2"), ("c", b"3")]
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    result = list(reader.scan("a", "b", include_end=True))
    assert [k for k, _ in result] == ["a", "b"]


def test_scan_empty_result(data_dir):
    entries = make_entries(10)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    reader = SSTableReader(meta.path)
    assert list(reader.scan("zzz:0", "zzz:9")) == []


# ------------------------------------------------------------------
# Corruption detection
# ------------------------------------------------------------------

def test_corrupt_footer_raises(data_dir):
    entries = make_entries(10)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    content = bytearray(meta.path.read_bytes())
    # Flip a byte in the CRC (5th byte from end, inside the footer's crc32 field)
    content[-(_FOOTER_SIZE - 8)] ^= 0xFF
    meta.path.write_bytes(bytes(content))
    with pytest.raises(ValueError, match="CRC mismatch"):
        SSTableReader(meta.path)


def test_wrong_magic_raises(data_dir):
    entries = make_entries(5)
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter(entries))
    content = bytearray(meta.path.read_bytes())
    # Corrupt the magic bytes in the footer (last 4 bytes)
    content[-4:] = b"\x00\x00\x00\x00"
    meta.path.write_bytes(bytes(content))
    with pytest.raises(ValueError, match="magic"):
        SSTableReader(meta.path)


# ------------------------------------------------------------------
# Empty SSTable
# ------------------------------------------------------------------

def test_empty_sstable(data_dir):
    meta = SSTableWriter.write(data_dir, level=0, seq=1, entries=iter([]))
    reader = SSTableReader(meta.path)
    assert reader.entry_count == 0
    assert reader.get("anything") is None
    assert list(reader.scan("a", "z")) == []
