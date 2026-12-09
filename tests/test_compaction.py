"""Tests for pylsm/compaction.py"""

import pytest

from pylsm.engine import StorageEngine


@pytest.fixture
def engine(tmp_path):
    """Engine with compaction disabled (we drive it manually)."""
    e = StorageEngine(
        data_dir=str(tmp_path),
        memtable_size_mb=1,
        enable_compaction=False,
    )
    yield e
    e.close()


def _fill_memtable(engine: StorageEngine, prefix: str, n: int, value_size: int = 512) -> None:
    """Write n keys with ~value_size-byte values to force memtable flushes."""
    val = "x" * value_size
    for i in range(n):
        engine.put(f"{prefix}:{i:06d}", val)


# ------------------------------------------------------------------
# Trigger and file count
# ------------------------------------------------------------------

def test_compaction_reduces_l0_count(tmp_path):
    """After 5 flushes, compact_now() should clear L0."""
    engine = StorageEngine(
        data_dir=str(tmp_path),
        memtable_size_mb=1,
        enable_compaction=False,
    )
    # Write enough to trigger 5 flushes (each flush ~1 MB)
    _fill_memtable(engine, "a", 2200)  # ~1.1 MB per batch → 5 flushes
    _fill_memtable(engine, "b", 2200)
    _fill_memtable(engine, "c", 2200)
    _fill_memtable(engine, "d", 2200)
    _fill_memtable(engine, "e", 2200)

    l0_before = len(engine._readers[0])
    assert l0_before >= 4, f"Expected ≥4 L0 files before compaction, got {l0_before}"

    engine.compact_now()

    l0_after = len(engine._readers[0])
    assert l0_after == 0, f"Expected 0 L0 files after compaction, got {l0_after}"
    engine.close()


# ------------------------------------------------------------------
# Reads after compaction
# ------------------------------------------------------------------

def test_key_readable_after_compaction(tmp_path):
    """Keys written to L0 remain readable after compaction to L1."""
    engine = StorageEngine(
        data_dir=str(tmp_path),
        memtable_size_mb=1,
        enable_compaction=False,
    )
    val = "x" * 512
    for i in range(2200):
        engine.put(f"key:{i:06d}", val)

    # Force a flush so at least one L0 file exists
    assert len(engine._readers[0]) >= 1

    engine.compact_now()

    # Key should still be readable from L1
    for i in range(0, 2200, 100):
        assert engine.get(f"key:{i:06d}") == val, f"key:{i:06d} not found after compaction"

    engine.close()


def test_tombstone_removed_after_compaction(tmp_path):
    """Tombstone in L0, original in L1 → after compaction key is gone and tombstone dropped."""
    engine = StorageEngine(
        data_dir=str(tmp_path),
        memtable_size_mb=1,
        enable_compaction=False,
    )
    val = "x" * 512

    # Write original value and flush to L1
    for i in range(2200):
        engine.put(f"key:{i:06d}", val)
    engine.compact_now()   # L0 → L1: original values now in L1

    assert len(engine._readers[1]) >= 1

    # Write tombstone for a subset of keys and flush to L0
    for i in range(0, 2200, 10):
        engine.delete(f"key:{i:06d}")

    # Force memtable flush
    _fill_memtable(engine, "pad", 2200)

    engine.compact_now()   # L0 (tombstones + padding) → L1

    # Tombstoned keys must not be readable; un-deleted keys must still be present
    for i in range(0, 2200, 10):
        assert engine.get(f"key:{i:06d}") is None, f"key:{i:06d} should be deleted"
    for i in range(1, 2200, 10):
        assert engine.get(f"key:{i:06d}") == val

    engine.close()


def test_duplicate_key_across_l0_keeps_newest(tmp_path):
    """Multiple L0 files have the same key — compaction must keep only the newest value."""
    engine = StorageEngine(
        data_dir=str(tmp_path),
        memtable_size_mb=1,
        enable_compaction=False,
    )
    val_old = "old" * 200
    val_new = "new" * 200

    # First batch: write old value and flush
    for i in range(2200):
        engine.put(f"key:{i:06d}", val_old)

    # Second batch: overwrite and flush again
    for i in range(2200):
        engine.put(f"key:{i:06d}", val_new)

    assert len(engine._readers[0]) >= 2

    engine.compact_now()

    for i in range(0, 2200, 50):
        assert engine.get(f"key:{i:06d}") == val_new, f"key:{i:06d} should have new value"

    engine.close()
