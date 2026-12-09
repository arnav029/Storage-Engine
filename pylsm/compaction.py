"""
Leveled compaction background thread.

Trigger conditions (checked after every flush):
- L0 file count >= l0_compaction_threshold (default 4)
- Periodic background wakeup every 30 seconds

L0 → L1 merge algorithm:
1. Snapshot L0 reader list under lock
2. Identify L1 files whose key range overlaps any L0 file
3. k-way merge via heapq: for same key, newest source (lowest priority) wins
4. Tombstones dropped only when no older version exists in L2+
5. Write merged output as new L1 SSTable(s) (~32 MB target file size)
6. Atomically swap metadata: add new L1, remove old L0 + superseded L1
7. Delete old files from disk

Thread safety: all engine._readers mutations happen under engine._lock.
Reads snapshot the reader list before searching — no lock held during disk I/O.
"""

from __future__ import annotations

import heapq
import logging
import threading
from typing import TYPE_CHECKING, Iterator

from pylsm.memtable import TOMBSTONE
from pylsm.sstable import SSTableReader, SSTableWriter

if TYPE_CHECKING:
    from pylsm.engine import StorageEngine

logger = logging.getLogger(__name__)

_L1_TARGET_BYTES = 32 * 1024 * 1024   # split L1 SSTables at 32 MB
_L1_MAX_BYTES = 40 * 1024 * 1024      # 40 MB L1 total → log warning for L1→L2


class CompactionThread(threading.Thread):
    def __init__(
        self,
        engine: StorageEngine,
        l0_compaction_threshold: int = 4,
    ) -> None:
        super().__init__(daemon=True, name="pylsm-compaction")
        self._engine = engine
        self._l0_threshold = l0_compaction_threshold
        self._trigger = threading.Event()
        self._stop_event = threading.Event()

    def trigger(self) -> None:
        """Signal that a compaction check should run (called after each flush)."""
        self._trigger.set()

    def stop(self) -> None:
        """Request graceful shutdown."""
        self._stop_event.set()
        self._trigger.set()   # wake up the wait() so the thread can exit

    def run(self) -> None:
        while not self._stop_event.is_set():
            self._trigger.wait(timeout=30.0)
            self._trigger.clear()
            if self._stop_event.is_set():
                break
            with self._engine._lock:
                l0_count = len(self._engine._readers[0])
            if l0_count >= self._l0_threshold:
                try:
                    self.compact_l0_to_l1()
                except Exception:
                    logger.exception("L0→L1 compaction failed")

    # ------------------------------------------------------------------
    # Core compaction logic (also called directly in tests)
    # ------------------------------------------------------------------

    def compact_l0_to_l1(self) -> None:
        """Run L0→L1 compaction synchronously."""
        engine = self._engine

        with engine._lock:
            l0_readers = list(engine._readers[0])
            l1_readers = list(engine._readers[1])
            higher_readers = [r for lvl in engine._readers[2:] for r in lvl]

        if not l0_readers:
            return

        l0_min = min(r.min_key for r in l0_readers)
        l0_max = max(r.max_key for r in l0_readers)

        overlapping_l1 = [
            r for r in l1_readers
            if r.min_key <= l0_max and r.max_key >= l0_min
        ]

        all_selected = l0_readers + overlapping_l1
        scan_min = min(r.min_key for r in all_selected)
        scan_max = max(r.max_key for r in all_selected)

        logger.info(
            "L0→L1 compaction: %d L0 + %d overlapping L1 files, range [%s, %s]",
            len(l0_readers), len(overlapping_l1), scan_min, scan_max,
        )

        # Build source iterators: L0 newest-first → priority 0, 1, …
        #                         L1 overlapping → priority len(l0_readers) (all same, L1 no overlaps)
        source_iters: list[tuple[int, Iterator]] = []
        for i, reader in enumerate(reversed(l0_readers)):   # newest L0 = priority 0
            source_iters.append((i, reader.scan(scan_min, scan_max, include_end=True)))
        l1_priority = len(l0_readers)
        for reader in overlapping_l1:
            source_iters.append((l1_priority, reader.scan(scan_min, scan_max, include_end=True)))

        merged = _kway_merge(source_iters)

        # Drop tombstones safely: only when no older version lives in L2+
        final: list[tuple[str, object]] = []
        for key, value in merged:
            if value is TOMBSTONE:
                if any(r.get(key) is not None for r in higher_readers):
                    final.append((key, value))   # keep — shadows an L2+ value
                # else: drop tombstone, nothing to shadow
            else:
                final.append((key, value))

        new_l1_readers = self._write_l1_files(final) if final else []

        # Atomic metadata swap
        l0_ids = {id(r) for r in l0_readers}
        l1_ids = {id(r) for r in overlapping_l1}
        with engine._lock:
            engine._readers[0] = [r for r in engine._readers[0] if id(r) not in l0_ids]
            engine._readers[1] = [r for r in engine._readers[1] if id(r) not in l1_ids]
            engine._readers[1].extend(new_l1_readers)
            engine._readers[1].sort(key=lambda r: int(r._path.stem))

        # Delete old files after metadata swap
        for r in l0_readers:
            try:
                r._path.unlink()
            except OSError:
                logger.warning("Could not delete compacted L0 file: %s", r._path)
        for r in overlapping_l1:
            try:
                r._path.unlink()
            except OSError:
                logger.warning("Could not delete compacted L1 file: %s", r._path)

        logger.info(
            "L0→L1 compaction done: removed %d L0, wrote %d new L1 file(s)",
            len(l0_readers), len(new_l1_readers),
        )

        self._check_l1_size()

    def _write_l1_files(self, entries: list[tuple[str, object]]) -> list[SSTableReader]:
        """Write entries to one or more L1 SSTables, splitting at _L1_TARGET_BYTES."""
        engine = self._engine
        readers: list[SSTableReader] = []
        i = 0
        while i < len(entries):
            chunk: list[tuple[str, object]] = []
            est_bytes = 0
            while i < len(entries) and est_bytes < _L1_TARGET_BYTES:
                key, value = entries[i]
                est_bytes += len(key.encode()) + (len(value) if value is not TOMBSTONE else 4)
                chunk.append((key, value))
                i += 1

            with engine._lock:
                engine._seq += 1
                seq = engine._seq

            meta = SSTableWriter.write(
                data_dir=engine._data_dir,
                level=1,
                seq=seq,
                entries=iter(chunk),
            )
            readers.append(SSTableReader(meta.path))

        return readers

    def _check_l1_size(self) -> None:
        with self._engine._lock:
            l1_readers = list(self._engine._readers[1])
        total = sum(r._path.stat().st_size for r in l1_readers if r._path.exists())
        if total > _L1_MAX_BYTES:
            logger.info(
                "L1 total size %.1f MB exceeds threshold; L1→L2 compaction not yet implemented",
                total / 1024 / 1024,
            )


# ------------------------------------------------------------------
# k-way merge helper
# ------------------------------------------------------------------

def _kway_merge(
    source_iters: list[tuple[int, Iterator]],
) -> list[tuple[str, object]]:
    """
    Merge k sorted (key, value) iterators.

    source_iters: list of (priority, iterator); lower priority = newer source (wins).
    Returns a deduplicated list sorted by key; for equal keys the lowest-priority
    source wins.  Values are stored out-of-band to avoid heap comparisons on
    TOMBSTONE objects.
    """
    heap: list[tuple[str, int, int, int]] = []   # (key, priority, counter, src_idx)
    iters: list[Iterator] = []
    value_map: dict[int, object] = {}            # counter → value
    ctr = 0

    for priority, it in source_iters:
        src_idx = len(iters)
        iters.append(it)
        try:
            key, value = next(it)
            value_map[ctr] = value
            heapq.heappush(heap, (key, priority, ctr, src_idx))
            ctr += 1
        except StopIteration:
            pass

    result: list[tuple[str, object]] = []
    last_key: str | None = None

    while heap:
        key, _priority, my_ctr, src_idx = heapq.heappop(heap)
        value = value_map.pop(my_ctr)

        if key != last_key:
            last_key = key
            result.append((key, value))
        # else: older duplicate for same key — discard

        try:
            next_key, next_value = next(iters[src_idx])
            value_map[ctr] = next_value
            heapq.heappush(heap, (next_key, _priority, ctr, src_idx))
            ctr += 1
        except StopIteration:
            pass

    return result
