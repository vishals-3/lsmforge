# Architecture
Write path: WAL append (CRC32 frame) -> memtable version -> flush at
threshold -> SSTable (sorted entries, sparse index, bloom) -> compaction
when table count hits trigger.
Read path: memtable versions + each SSTable (bloom gate, index seek,
newest seq <= snapshot wins); tombstone = deleted.
Recovery: load SSTables (CRC verified, corrupt table = hard error), then
replay WAL frames until first torn/corrupt frame.
Tradeoffs: write amplification from full-merge compaction vs read
amplification from many tables; bloom bits/key vs false positives;
snapshot retention (old versions kept in memtable/SSTables until compaction).
