# lsmforge

A log-structured merge-tree (LSM) storage engine in header-only C++17:
CRC32-framed write-ahead log, MVCC memtable with snapshot reads, SSTables
with sparse index + bloom filters, tombstones, range scans, and
size-tiered compaction. The storage layer under RocksDB/LevelDB/Cassandra,
built small enough to read end to end.

## Design
- **WAL first** — every write is framed `[len][crc32][payload]` and flushed
  before it touches the memtable. Recovery replays valid frames and stops
  at a torn/corrupt tail instead of failing open.
- **MVCC versions** — each key keeps versions by sequence number;
  `get_at(key, snapshot)` reads as-of any past sequence, tombstones included.
- **SSTables** — flush sorts the memtable into an immutable table with a
  sparse index (every 16th key) and a ~10 bits/key double-hashing bloom
  filter, so absent-key lookups usually never touch entries.
- **Compaction** — merging all tables keeps the newest version per key and
  drops tombstones (safe only on a full merge; noted in code).
- **Scan** — merges memtable + SSTables newest-wins, sorted, tombstone-free.

## Measured (this repo's bench, 200k keys, 100-byte values)
- Puts: ~58,800 ops/s (WAL append + flush + compaction included)
- Point gets, present: ~50,100 ops/s
- Point gets, absent: ~3,910,000 ops/s (bloom filters skip ~99.6% of
  absent-key table probes in tests; 999,230 skips in bench)
- 24 flushes, 7 compactions, 3 live SSTables at end of bench

## Build / test
```bash
g++ -std=c++17 -O2 -Iinclude tests/test_lsm.cpp -o test_lsm && ./test_lsm
g++ -std=c++17 -O2 -Iinclude bench/bench.cpp -o bench && ./bench 200000
```
Tests: MVCC snapshot + tombstone, flush/reopen, WAL replay, torn-tail
recovery, cross-SSTable overwrite, compaction, scan merge, bloom
false-positive rate.

## Limits (honest)
SSTables are loaded into memory on open (index/bloom model the on-disk
layout, entries are not paged); single-threaded; compaction is full-merge,
not leveled. See ARCHITECTURE.md.
