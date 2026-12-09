"""Tests for pylsm/engine.py — Phase 1 (no compaction)."""

import pytest

from pylsm.engine import StorageEngine


@pytest.fixture
def db(tmp_path):
    engine = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=4)
    yield engine
    engine.close()


# ------------------------------------------------------------------
# Basic put / get / delete
# ------------------------------------------------------------------

def test_put_get(db):
    db.put("name", "Arnav")
    assert db.get("name") == "Arnav"


def test_get_missing_returns_none(db):
    assert db.get("ghost") is None


def test_overwrite_returns_latest(db):
    db.put("k", "first")
    db.put("k", "second")
    assert db.get("k") == "second"


def test_delete_returns_none(db):
    db.put("k", "v")
    db.delete("k")
    assert db.get("k") is None


def test_delete_missing_key_is_safe(db):
    db.delete("never_written")
    assert db.get("never_written") is None


def test_put_various_value_types(db):
    db.put("str",   "hello")
    db.put("int",   42)
    db.put("float", 3.14)
    db.put("dict",  {"a": 1, "b": [1, 2, 3]})
    db.put("list",  [1, "two", None])
    db.put("none",  None)
    assert db.get("str")   == "hello"
    assert db.get("int")   == 42
    assert abs(db.get("float") - 3.14) < 1e-9
    assert db.get("dict")  == {"a": 1, "b": [1, 2, 3]}
    assert db.get("list")  == [1, "two", None]
    assert db.get("none")  is None


# ------------------------------------------------------------------
# scan()
# ------------------------------------------------------------------

def test_scan_basic(db):
    for i in range(10):
        db.put(f"key:{i:04d}", i)
    result = list(db.scan("key:0003", "key:0007"))
    assert [k for k, _ in result] == [f"key:{i:04d}" for i in range(3, 7)]


def test_scan_include_end(db):
    for ch in "abcde":
        db.put(ch, ch)
    result = list(db.scan("b", "d", include_end=True))
    assert [k for k, _ in result] == ["b", "c", "d"]


def test_scan_excludes_tombstones(db):
    db.put("a", 1)
    db.put("b", 2)
    db.put("c", 3)
    db.delete("b")
    result = dict(db.scan("a", "d"))
    assert "b" not in result
    assert result["a"] == 1
    assert result["c"] == 3


# ------------------------------------------------------------------
# WAL crash recovery
# ------------------------------------------------------------------

def test_crash_recovery_put(tmp_path):
    """Data written to WAL survives a simulated crash (engine closed without flush)."""
    db1 = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=100)
    for i in range(500):
        db1.put(f"k:{i}", i)
    # Simulate crash: close WAL writer but do NOT call db1.close() (which would flush)
    db1._wal_writer.close()

    db2 = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=100)
    try:
        for i in range(500):
            assert db2.get(f"k:{i}") == i, f"Missing key k:{i} after recovery"
    finally:
        db2.close()


def test_crash_recovery_delete(tmp_path):
    """A delete written to WAL is replayed correctly on recovery."""
    db1 = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=100)
    db1.put("to_delete", "value")
    db1.delete("to_delete")
    db1._wal_writer.close()  # simulate crash

    db2 = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=100)
    try:
        assert db2.get("to_delete") is None
    finally:
        db2.close()


# ------------------------------------------------------------------
# Memtable flush → L0 SSTable
# ------------------------------------------------------------------

def test_flush_creates_sstable(tmp_path):
    """Exceeding memtable threshold triggers flush; key readable from L0 SSTable."""
    db = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=1)
    # Write > 1MB of data to trigger a flush
    value = "x" * 1024   # 1 KB per key
    for i in range(1200):
        db.put(f"key:{i:06d}", value)

    l0_files = list((tmp_path / "L0").glob("*.sst"))
    assert len(l0_files) >= 1, "Expected at least one L0 SSTable after exceeding threshold"

    # All keys must still be readable
    for i in range(1200):
        assert db.get(f"key:{i:06d}") == value
    db.close()


def test_key_spans_memtable_and_l0(tmp_path):
    """A key written before flush (in L0) and a newer version in memtable resolves correctly."""
    db = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=1)

    # Write old version and flush it to L0
    db.put("overlap", "old_value")
    db._flush_memtable()

    # Write new version — sits in memtable
    db.put("overlap", "new_value")

    assert db.get("overlap") == "new_value"
    db.close()


def test_tombstone_in_memtable_shadows_l0(tmp_path):
    """A delete in memtable hides an older value that was flushed to L0."""
    db = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=1)

    db.put("key", "old")
    db._flush_memtable()

    db.delete("key")

    assert db.get("key") is None
    db.close()


# ------------------------------------------------------------------
# Persistence: close + reopen
# ------------------------------------------------------------------

def test_reopen_reads_sstables(tmp_path):
    """Data flushed to SSTables is present after reopening the engine."""
    db1 = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=1)
    value = "y" * 1024
    for i in range(1200):
        db1.put(f"key:{i:06d}", value)
    db1.close()

    db2 = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=1)
    try:
        for i in range(1200):
            assert db2.get(f"key:{i:06d}") == value
    finally:
        db2.close()


# ------------------------------------------------------------------
# stats()
# ------------------------------------------------------------------

def test_stats_structure(db):
    db.put("a", 1)
    s = db.stats()
    assert "memtable_size_bytes" in s
    assert "memtable_entries" in s
    assert "sstable_counts_by_level" in s
    assert "total_sstables" in s


def test_stats_after_flush(tmp_path):
    db = StorageEngine(data_dir=str(tmp_path), memtable_size_mb=1)
    value = "z" * 1024
    for i in range(1200):
        db.put(f"k:{i}", value)
    s = db.stats()
    assert s["sstable_counts_by_level"][0] >= 1
    db.close()
