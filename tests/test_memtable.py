"""Tests for pylsm/memtable.py"""

import pytest

from pylsm.memtable import TOMBSTONE, Memtable


@pytest.fixture
def mt():
    return Memtable()


# ------------------------------------------------------------------
# Basic put / get
# ------------------------------------------------------------------

def test_put_get_roundtrip(mt):
    mt.put("key", b"value")
    assert mt.get("key") == b"value"


def test_get_missing_returns_none(mt):
    assert mt.get("nonexistent") is None


def test_overwrite_returns_latest(mt):
    mt.put("k", b"first")
    mt.put("k", b"second")
    assert mt.get("k") == b"second"


def test_multiple_keys(mt):
    for i in range(100):
        mt.put(f"key:{i:04d}", f"val:{i}".encode())
    for i in range(100):
        assert mt.get(f"key:{i:04d}") == f"val:{i}".encode()


# ------------------------------------------------------------------
# Delete / tombstone
# ------------------------------------------------------------------

def test_delete_returns_tombstone(mt):
    mt.put("k", b"v")
    mt.delete("k")
    assert mt.get("k") is TOMBSTONE


def test_delete_unseen_key_returns_tombstone(mt):
    mt.delete("never_written")
    assert mt.get("never_written") is TOMBSTONE


def test_put_after_delete_recovers_key(mt):
    mt.put("k", b"v1")
    mt.delete("k")
    mt.put("k", b"v2")
    assert mt.get("k") == b"v2"


# ------------------------------------------------------------------
# scan()
# ------------------------------------------------------------------

def test_scan_basic(mt):
    for ch in "abcde":
        mt.put(ch, ch.encode())
    result = list(mt.scan("b", "d"))
    assert [k for k, _ in result] == ["b", "c"]


def test_scan_inclusive_start_exclusive_end(mt):
    for i in range(10):
        mt.put(f"{i:02d}", b"v")
    result = list(mt.scan("03", "07"))
    keys = [k for k, _ in result]
    assert keys == ["03", "04", "05", "06"]


def test_scan_include_end(mt):
    for ch in "abcde":
        mt.put(ch, ch.encode())
    result = list(mt.scan("b", "d", include_end=True))
    assert [k for k, _ in result] == ["b", "c", "d"]


def test_scan_yields_tombstones(mt):
    mt.put("a", b"v")
    mt.delete("b")
    mt.put("c", b"v")
    result = dict(mt.scan("a", "d"))
    assert result["b"] is TOMBSTONE


def test_scan_empty_range(mt):
    mt.put("z", b"v")
    assert list(mt.scan("a", "b")) == []


# ------------------------------------------------------------------
# Size / flush
# ------------------------------------------------------------------

def test_size_increases_on_put(mt):
    mt.put("hello", b"world")
    assert mt.size_bytes > 0


def test_size_decreases_on_overwrite(mt):
    mt.put("k", b"a" * 100)
    size_before = mt.size_bytes
    mt.put("k", b"b")
    assert mt.size_bytes < size_before


def test_is_full(mt):
    assert not mt.is_full(100)
    mt.put("k" * 50, b"v" * 50)
    assert mt.is_full(50)


def test_flush_entries_sorted(mt):
    for ch in reversed("edcba"):
        mt.put(ch, ch.encode())
    keys = [k for k, _ in mt.flush_entries()]
    assert keys == sorted(keys)


def test_flush_entries_includes_tombstones(mt):
    mt.put("a", b"v")
    mt.delete("b")
    entries = dict(mt.flush_entries())
    assert entries["b"] is TOMBSTONE


def test_len(mt):
    assert len(mt) == 0
    mt.put("a", b"1")
    mt.put("b", b"2")
    assert len(mt) == 2
    mt.delete("a")
    assert len(mt) == 2   # tombstone still occupies a slot
