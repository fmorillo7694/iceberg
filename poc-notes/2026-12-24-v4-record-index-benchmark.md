# V4 record-index benchmark: Flink state vs Iceberg-metadata index vs cached (local only)

Finished 2026-12-22 (the file carries the item's planned date). Branch `poc-flink-index-dv-writer`, four local commits on top of `67df8091a`, not pushed and not shared:

- `3e926e2d9` RecordIndexStore interface + Flink-state wrap (A)
- `57fe66abd` MockHFileStore shared record index (B)
- `358729cab` TTL/LRU cache decorator (C)
- `887d0ecc1` benchmark harness, store fixes found while running, raw results

Plan: `reports/2026-12-22-v4-record-index-benchmark-plan.md`. Raw JSON per cell: `poc-notes/record-index-benchmark/results/` in the branch (also `flink/v2.3/flink/build/reports/record-index-benchmark/`).

## Summary

- **On a local disk, the shared-index shape (B) keeps up with Flink keyed state (A).** At 10M keys, B did 209k random upserts/s against A's 200k/s, and 229k against 179k clustered. C (B plus a 1M-entry cache) did 174k random at a 10% hit rate. Two rounds agree within 4% (table 4).
- **B costs about 28% more bytes per key** (16.8 vs 13.1 B/key at 10M). Part of that is entries not yet compacted: 11,975,495 entries for 10M keys, or 13.7 B per stored entry.
- **B takes the index out of Flink state.** The native savepoint at 10M is 3,833,447 bytes for B against 131,230,880 for A, and the largest incremental checkpoint is 3,698,029 against 131,212,848.
- **C pays off only at high hit rates.** At 99.1% hits it did 480k random upserts/s against 392k for B and 362k for A on the same hot-key workload. At 10% hits it was slower than B (174k vs 209k). The cache costs about 160 bytes of heap per entry (370 MB vs 217 MB at 1M cached entries).
- **The per-entry DV pointer costs 5 to 7 B/key at 10M** (worst case: every entry carries one), and buys nothing for Iceberg V3 DVs: a row's offset in a DV is its position, which the entry already holds. See [the DV pointer](#the-dv-pointer).
- **The failure suite passes 31/31 on all three stores**, in both `upsert-stale-restore` modes, with the same verdict per scenario except one timing-dependent stress case (k4x) that also flips on A.
- **What this does not show:** the object-store cost of B. Every B lookup that misses the write buffer reads one 4 KB block (989,858 block reads for 1,000,000 upserts at 10M). Here that is a page-cache copy; on S3 it would be a ranged GET each. These numbers are a lower bound for B and an argument for C, or for a local block cache, on remote storage.

## Setup

- In-JVM MiniCluster, Flink 2.3, HadoopCatalog on the local file system, V3 tables, unpartitioned, parallelism 2, max parallelism 128, 1 s checkpoints, RocksDB incremental checkpoints, 1.5 GB test heap. Laptop numbers.
- Harness: `DynamicIndexDvBenchmark.recordIndex` (dynamic sink, one table). Load N keys, start the job, bootstrap the index, then a random phase and a clustered phase of N/10 upserts each, in two batches per phase.
- **Throughput is drain-timed:** after each batch the source waits until the writers have looked up every key of the batch, so checkpoint waits are excluded. The older `dynamicTables` harness times whole phases, which at 1M is dominated by the checkpoint waits (25k/s for every store).
- Latencies are per store call, measured inside the writer (`RecordIndexMetrics`, log-linear histogram, within about 6%).
- Index bytes: A is the native savepoint. B and C are the live index files plus the native savepoint.
- Shards for B and C: 10 at 100k, 100 at 1M, 1000 at 10M. C's cache: 500,000 entries per subtask (1M total), TTL 10 min.
- **C hit-rate sweep:** the random phase picks one of the first 100k keys with the given probability, after touching them all in the warm phase. The hit rate is measured, not set. A and B were run on the 0.99 workload as references.
- One heavy run at a time, `resource_status` checked before each 10M run. Every cell checked that the table holds exactly N live rows afterwards, and all 27 cells did.

## Headline numbers

All cells, round 1. At 100k, a phase takes 100 to 250 ms, so those rows are noisy. Trust the 10M rows.

| keys | store | DV ptr | bootstrap, max subtask (ms) | random upserts/s | clustered upserts/s | get p50 / p99 / p99.9 (µs), random | checkpoint p50 / max (ms) | index bytes/key | heap after GC (MB) |
|---|---|---|---|---|---|---|---|---|---|
| 100k | A | no | 215 | 72k | 104k | 2.9 / 21.0 / 67.6 | 128 / 323 | 12.4 | 89 |
| 100k | B | no | 160 | 58k | 98k | 9.0 / 100 / 836 | 123 / 426 | 15.8 | 95 |
| 100k | C | no | 182 | 56k | 62k | 0.9 / 3.1 / 15.6 | 143 / 443 | 15.8 | 105 |
| 100k | A | yes | 184 | 70k | 72k | 3.1 / 22.0 / 71.7 | 124 / 237 | 15.1 | 90 |
| 100k | B | yes | 138 | 56k | 91k | 7.0 / 64.5 / 1606 | 128 / 221 | 18.9 | 86 |
| 100k | C | yes | 184 | 51k | 179k | 1.0 / 3.0 / 15.6 | 122 / 232 | 18.9 | 101 |
| 1,000k | A | no | 1,133 | 153k | 276k | 3.3 / 17.9 / 28.2 | 128 / 237 | 11.8 | 92 |
| 1,000k | B | no | 875 | 117k | 253k | 5.0 / 21.0 / 336 | 116 / 266 | 15.6 | 101 |
| 1,000k | C | no | 1,173 | 158k | 173k | 0.9 / 2.4 / 15.1 | 125 / 275 | 15.6 | 244 |
| 1,000k | A | yes | 1,155 | 151k | 257k | 3.4 / 16.1 / 28.2 | 129 / 251 | 13.9 | 90 |
| 1,000k | B | yes | 1,001 | 124k | 251k | 4.7 / 27.1 / 705 | 129 / 292 | 20.3 | 96 |
| 1,000k | C | yes | 1,246 | 139k | 179k | 0.9 / 2.1 / 12.5 | 118 / 267 | 20.3 | 246 |
| 10,000k | A | no | 11,209 | 200k | 179k | 5.5 / 24.1 / 31.2 | 212 / 3,095 | 13.1 | 103 |
| 10,000k | B | no | 11,501 | 209k | 229k | 5.0 / 13.6 / 483 | 819 / 3,333 | 16.8 | 217 |
| 10,000k | C | no | 14,895 | 174k | 191k | 6.0 / 17.9 / 639 | 693 / 3,679 | 16.8 | 370 |
| 10,000k | A | yes | 11,764 | 163k | 173k | 7.3 / 28.2 / 52.2 | 218 / 3,416 | 18.2 | 101 |
| 10,000k | B | yes | 13,134 | 209k | 231k | 5.0 / 15.1 / 451 | 235 / 3,206 | 24.1 | 232 |
| 10,000k | C | yes | 17,899 | 175k | 186k | 6.0 / 22.0 / 639 | 547 / 3,896 | 24.1 | 384 |

Round 1 against round 2 at 10M, without the DV pointer:

| cell | random upserts/s r1 / r2 | clustered r1 / r2 | get p50 µs r1 / r2 |
|---|---|---|---|
| A 10M | 200k / 201k | 179k / 182k | 5.5 / 5.5 |
| B 10M | 209k / 211k | 229k / 231k | 5.0 / 5.0 |
| C 10M | 174k / 181k | 191k / 194k | 6.0 / 6.0 |

How to read the rows:

- **A versus the earlier POC numbers:**
  - Refactoring A behind the interface did not move it. Before and after the refactor at 1M, `dynamicTables` gave 11,833,637 vs 11,850,240 savepoint bytes and 4022 vs 3996 ms random phase.
  - The 10M bootstrap here (11.2 s) matches the 10.9 to 11.5 s of `2026-11-13-v4-failure-and-resource-comparison.md`, and 13.1 B/key is near the "about 15 bytes per key" there.
  - Throughput is not comparable to that report: different harness and timing.
- **B's lookup path:**
  - A bloom filter per file skips most files (1,781,276 skips for 990,058 probes at 10M), and a probe reads one block.
  - p50 5.0 µs is close to A's 5.5 µs, because RocksDB at 10M also reads blocks.
  - B's tail is worse: p99.9 483 µs against 31 µs. That is not profiled; likely block reads that miss the page cache, plus GC.
- **B's checkpoints:**
  - Each checkpoint writes one file per dirty shard. A store flush took 2.7 ms at p50 and 512 ms at p99 at 10M.
  - Checkpoint p50 was 819 ms in round 1 and 212 ms in round 2, so this varies between runs.
  - In the random phase, B wrote 13,792,549 bytes of index files for 1M upserts.
- **C at uniform access is B plus overhead:** with 10% hits it is 14 to 17% slower than B on random upserts (both rounds) and 17% slower on clustered ones. Bootstrap is also slower (14.9 s vs 11.5 s), because every bootstrapped key goes through the cache too.

## Bytes per key, with and without the DV pointer

| keys | store | bytes/key without DV ptr | with DV ptr | DV ptr cost (B/key) |
|---|---|---|---|---|
| 100k | A | 12.4 | 15.1 | +2.7 |
| 100k | B | 15.8 | 18.9 | +3.1 |
| 100k | C | 15.8 | 18.9 | +3.1 |
| 1,000k | A | 11.8 | 13.9 | +2.1 |
| 1,000k | B | 15.6 | 20.3 | +4.7 |
| 1,000k | C | 15.6 | 20.3 | +4.7 |
| 10,000k | A | 13.1 | 18.2 | +5.1 |
| 10,000k | B | 16.8 | 24.1 | +7.3 |
| 10,000k | C | 16.8 | 24.1 | +7.2 |

### The DV pointer

The approved entry shape adds `dv_file_path` and `dv_offset` to each entry. The writer does not know a row's DV when it indexes the row, so the benchmark fills in a stand-in for every entry: the data file's puffin path and a per-file blob offset. That is the worst case; a real index would leave the field null for most fresh rows.

- **Cost:** +5.1 B/key on A and +7.3 on B at 10M. On A it also costs throughput: 200k to 163k random, with get p50 going from 5.5 to 7.3 µs (a `long[]` value instead of a `Long`). B's throughput did not change (209k in both).
- **Benefit:** none in this pipeline, and little in general. For a V3 deletion vector, the "offset into the DV bitmap" of a row is the row's position, which the entry already has as `file_position`. The information a reader lacks is where the data file's current DV lives (puffin path, blob offset, length). That is one value per data file, not per key.
- **Recommendation:** carry the DV location in a per-file side table (the Flink POC already keeps a file dictionary), not in each entry. Then the per-key cost is zero, and a DV rewrite updates one row per file instead of every key of that file.

## Lookup latency by hit rate (C, 10M keys)

<svg xmlns="http://www.w3.org/2000/svg" width="640" height="360" viewBox="0 0 640 360" font-family="sans-serif" font-size="12">
<rect x="0" y="0" width="640" height="360" fill="white"/>
<text x="320.0" y="18" text-anchor="middle" font-size="13">C lookup latency vs measured cache hit rate (10M keys, 1M random upserts, in-JVM)</text>
<line x1="70" y1="284.5" x2="620" y2="284.5" stroke="#ddd"/><text x="62" y="288.5" text-anchor="end">1 µs</text>
<line x1="70" y1="199.6" x2="620" y2="199.6" stroke="#ddd"/><text x="62" y="203.6" text-anchor="end">10 µs</text>
<line x1="70" y1="114.8" x2="620" y2="114.8" stroke="#ddd"/><text x="62" y="118.8" text-anchor="end">100 µs</text>
<line x1="70" y1="30.0" x2="620" y2="30.0" stroke="#ddd"/><text x="62" y="34.0" text-anchor="end">1000 µs</text>
<line x1="70.0" y1="30" x2="70.0" y2="310" stroke="#eee"/><text x="70.0" y="328" text-anchor="middle">0%</text>
<line x1="207.5" y1="30" x2="207.5" y2="310" stroke="#eee"/><text x="207.5" y="328" text-anchor="middle">25%</text>
<line x1="345.0" y1="30" x2="345.0" y2="310" stroke="#eee"/><text x="345.0" y="328" text-anchor="middle">50%</text>
<line x1="482.5" y1="30" x2="482.5" y2="310" stroke="#eee"/><text x="482.5" y="328" text-anchor="middle">75%</text>
<line x1="620.0" y1="30" x2="620.0" y2="310" stroke="#eee"/><text x="620.0" y="328" text-anchor="middle">100%</text>
<text x="345.0" y="352" text-anchor="middle">measured cache hit rate</text>
<rect x="70" y="30" width="550" height="280" fill="none" stroke="#888"/>
<polyline fill="none" stroke="#1f77b4" stroke-width="2" points="125.1,218.4 174.5,220.0 372.6,280.3 570.5,289.2 615.0,290.5"/>
<circle cx="125.1" cy="218.4" r="3" fill="#1f77b4"/>
<circle cx="174.5" cy="220.0" r="3" fill="#1f77b4"/>
<circle cx="372.6" cy="280.3" r="3" fill="#1f77b4"/>
<circle cx="570.5" cy="289.2" r="3" fill="#1f77b4"/>
<circle cx="615.0" cy="290.5" r="3" fill="#1f77b4"/>
<polyline fill="none" stroke="#ff7f0e" stroke-width="2" points="125.1,178.2 174.5,180.3 372.6,192.8 570.5,188.4 615.0,223.4"/>
<circle cx="125.1" cy="178.2" r="3" fill="#ff7f0e"/>
<circle cx="174.5" cy="180.3" r="3" fill="#ff7f0e"/>
<circle cx="372.6" cy="192.8" r="3" fill="#ff7f0e"/>
<circle cx="570.5" cy="188.4" r="3" fill="#ff7f0e"/>
<circle cx="615.0" cy="223.4" r="3" fill="#ff7f0e"/>
<polyline fill="none" stroke="#d62728" stroke-width="2" points="125.1,46.5 174.5,46.5 372.6,42.9 570.5,46.5 615.0,178.2"/>
<circle cx="125.1" cy="46.5" r="3" fill="#d62728"/>
<circle cx="174.5" cy="46.5" r="3" fill="#d62728"/>
<circle cx="372.6" cy="42.9" r="3" fill="#d62728"/>
<circle cx="570.5" cy="46.5" r="3" fill="#d62728"/>
<circle cx="615.0" cy="178.2" r="3" fill="#d62728"/>
<line x1="70" y1="221.6" x2="620" y2="221.6" stroke="#555" stroke-dasharray="6,3"/>
<line x1="70" y1="225.2" x2="620" y2="225.2" stroke="#555" stroke-dasharray="2,3"/>
<line x1="470" y1="40" x2="490" y2="40" stroke="#1f77b4" stroke-width="2"/><text x="496" y="44">C p50</text>
<line x1="470" y1="56" x2="490" y2="56" stroke="#ff7f0e" stroke-width="2"/><text x="496" y="60">C p99</text>
<line x1="470" y1="72" x2="490" y2="72" stroke="#d62728" stroke-width="2"/><text x="496" y="76">C p99.9</text>
<line x1="470" y1="88" x2="490" y2="88" stroke="#555" stroke-dasharray="6,3"/><text x="496" y="92">A p50, uniform</text>
<line x1="470" y1="104" x2="490" y2="104" stroke="#555" stroke-dasharray="2,3"/><text x="496" y="108">B p50, uniform</text>
</svg>

| store | hot-key fraction | measured cache hit rate | get p50 / p99 / p99.9 (µs) | block reads | random upserts/s | clustered upserts/s | heap after GC (MB) |
|---|---|---|---|---|---|---|---|
| C | 0.00 | 10.0% | 6.0 / 17.9 / 639 | 913,100 | 174k | 191k | 370 |
| C | 0.10 | 19.0% | 5.8 / 16.9 / 639 | 825,589 | 192k | 181k | 385 |
| C | 0.50 | 55.0% | 1.1 / 12.0 / 705 | 458,628 | 229k | 164k | 387 |
| C | 0.90 | 91.0% | 0.9 / 13.6 / 639 | 91,728 | 356k | 125k | 378 |
| C | 0.99 | 99.1% | 0.8 / 5.2 / 17.9 | 9,328 | 480k | 119k | 365 |
| B | 0.99 | n/a | 0.6 / 10.0 / 319 | 208,993 | 392k | 190k | 223 |
| A | 0.99 | n/a | 1.8 / 8.1 / 24.1 | 0 | 362k | 192k | 97 |

- The sweep reached 10.0%, 19.0%, 55.0%, 91.0% and 99.1% hits. The targets were 10/50/90/99%; the knob is the share of hot keys, and cold keys also hit sometimes.
- **B is also fast on a hot workload.** At 0.99 its p50 is 0.6 µs, because hot keys sit in the write buffer or the newest small files. So C's gain over B at 99% hits is 22% on random upserts (480k vs 392k), not an order of magnitude.
- **C's clustered phase gets slower as the hot fraction grows:** 191k at uniform access, 119k at 0.99. The clustered keys miss the cache and evict the hot set. Not profiled, so whether the cost is cache churn or GC is open.

## Failure scenarios

`TestIcebergSinkFailureScenarios` (the 31-scenario suite, single-table sink) on each store, with `upsert-stale-restore` set to `fail` and to `rebuild`. All tests pass in every run. Verdicts:

| store | fail: OK / LOUD | rebuild: OK / LOUD | SILENT (wrong rows, no error) |
|---|---|---|---|
| A `index-dv` | 24 / 7 | 29 / 2 | 0 |
| B `iceberg-record-index` | 23 / 8 | 29 / 2 | 0 |
| C `iceberg-record-index-cached` | 23 / 8 | 30 / 1 | 0 |

- The LOUD sets are the same on all three stores (`c3b`, `c3c`, `c5`, `p1`, `s2`, `s3`, `s5b` with `fail`; `p1` with `rebuild`), except `k4x`.
- `k4x` (back-to-back external full rewrites) is reported, not asserted: its result depends on how many rewrites land before a sink commit. In the A `fail` run only 1 rewrite committed and it was OK. Run alone twice on A, with 47 and 58 rewrites committed, it was LOUD both times, the same "Cannot commit, missing data files" failure B and C showed. It is timing, not the store.
- The `rebuild` runs exercise B's `clear()`: each run logged 12 index rebuilds.
- Also green on B and C:
  - `TestDynamicIcebergSinkIndexDv`: 14/14, including the savepoint rescale from 2 to 4.
  - `TestDynamicIcebergSinkIndexDvCompaction`: 20/20.
  - `TestIcebergSinkIndexDv`: 49 pass and 41 skipped by assumptions, as on A. It includes `savepointRestoreRescalesKeyedIndex` and `staleRestoreRebuildsIndexAtNewParallelism`.
  - On B, the first `TestIcebergSinkIndexDv` run had one failure in the table-maintenance trigger ("Lock time is null, Can't release lock"), outside the store. It passed on rerun.
- A rescale from 4 to 2 was not run.

## Which wins under which conditions

- **Flink-only job, index on local disk, uniform keys:** no store is more than 13% slower than A on upserts at 10M (C random), and B is faster on clustered upserts. A is the smallest (13.1 B/key, about 100 MB heap) and the simplest. Its weak spot is the 131 MB first checkpoint and savepoint, which grow with the key count.
- **Large state, frequent savepoints or rescales, or several engines writing:** B. Its Flink state stays at a few MB, and its index is plain files any engine can read. It costs about 28% more bytes and about twice the heap here (217 vs 103 MB: footers, bloom filters, write buffers, open readers; not profiled).
- **Hot-key workloads on remote index storage:** C. Its gain is small on a local disk and large wherever a miss is a network round trip, and it bounds engine memory by the cache size. At low hit rates it is slower than B and uses 160 bytes of heap per cached entry for nothing.
- **Remote index storage without a cache (B on S3 as built):** not viable for per-record upserts. B did one block read per upsert, and each would be a GET. That case needs batching of lookups per checkpoint, or a block cache, and was not measured.

Against the plan's claim:

- "Within a small constant factor of A on write throughput": holds here: 0.87x to 1.28x of A at 10M.
- "Removes state growing unbounded": only half. The index moves out of Flink state, but B's heap still grows with the number of index files, and the index itself grows with the keys.
- "Engine-agnostic": shown only by the shape of the interface. The store's lookup path has no Flink calls, except one: Flink's key-group hash, used to void a subtask's keys on rebuild.
- Scan latency was not measured. All three stores write the same data files and DVs, so the read side is the same by construction.

## Deviations from #16961

[#16961](https://github.com/apache/iceberg/pull/16961) (pvary, "Spec: Secondary index specification", open, last updated 2026-12-21) defines an index as extracts, one per source-table snapshot. Each extract has a tracking file that lists region files: Iceberg data files whose entries are ordered by an ordering key such as `bucket(256, key), key`. `_file` and `_pos` identity columns are the recommended way to point back to the row. MockHFileStore differs:

- **Format:** a custom sorted binary file per shard (prefix-encoded keys, 4 KB blocks, block index, bloom filter), not Parquet region files with a tracking file.
- **Overlapping files:** each checkpoint adds one file per shard, and files are merged after more than 8. #16961 requires an extract's region files to hold disjoint key ranges.
  - Under random upserts every region is touched every commit, so a writer that follows #16961 would rewrite each touched region file: copy-on-write.
  - The benchmark counted the bytes that would cost: 280,271,157 bytes in the random phase at 10M, against 13,792,549 bytes B wrote. That is about 20 times more, and an upper bound, because it counts overlapping files.
  - This is the main open question for a streaming writer against #16961: allow delta region files within an extract, or accept the rewrite cost.
- **Versioning:** the index is versioned by Flink checkpoint (the live file list in operator state), which matches this sink's one snapshot per checkpoint. It is not an index commit next to the table commit.
- **Entry extras:** each entry carries a snapshot id stand-in (the checkpoint id) and the optional DV pointer, neither of which is in #16961.
- **Shard assignment:** an FNV hash of the key bytes. The rebuild markers use Flink's key-group hash.

## Caveats

- In-JVM, local disk, one laptop. The index files sit in the OS page cache, so B's reads are memory copies. Numbers are directional.
- MockHFileStore is not spec-faithful (above). It has no compression, no GC of replaced files, and restored files are never merged.
- **Storage path matters more than the store design.** With the Hadoop local file system, B created files at about 39 ms each (1000 files in 39 s), probably from permission calls. The first 10M B run hit the 10-minute checkpoint timeout during bootstrap and the job restarted. Writing index files through `org.apache.iceberg.Files` brought the 10M bootstrap to 11.5 s. All reported numbers use that path. At 1M through the Hadoop file system, B did 78k to 85k random upserts/s with a 5.0 to 5.1 s bootstrap; through `Files` it did 117k to 124k with 0.9 to 1.0 s.
- The reader pool keeps up to 16,384 streams open per subtask, standing in for ranged GETs without an open. With a 64-stream pool, B at 1M spent its time reopening files: 3.8k to 4.9k random upserts/s, get p99 2.0 to 2.6 ms.
- 4 KB blocks were chosen to match RocksDB's default. With 16 KB blocks and linear scans, B's get p50 was 32 µs at 100k.
- Heap is measured after one `System.gc()` at the end of the run, so it is rough.
- Not profiled: B's p99.9 tail, C's clustered slowdown, the heap breakdown.
- Two rounds at 10M without the DV pointer; one round elsewhere.

## Files

- `flink/v2.3/flink/src/main/java/org/apache/iceberg/flink/sink/recordindex/`:
  - `RecordIndexStore`: the interface.
  - `FlinkKeyedStateStore`: A.
  - `MockHFileStore`: B.
  - `CachedRecordIndexStore`: C.
  - `TimedRecordIndexStore`, `RecordIndexMetrics`, `RecordIndexStores`: timing, counters, factory.
- `IndexDvDataWriter` and `DynamicIndexDvDataWriter` take the store from `upsert-mode`: `index-dv`, `iceberg-record-index` or `iceberg-record-index-cached`.
- Store options: `upsert-record-index-dv-pointer`, `upsert-record-index-shards`, `upsert-record-index-cache-size`, `upsert-record-index-cache-ttl-ms`.
- Tests: `TestMockHFileStore` (5), `TestCachedRecordIndexStore` (4). The index suites run on another store with `INDEX_DV_UPSERT_MODE=<mode>`.
- One benchmark cell: `poc-notes/record-index-benchmark/run-cell.sh LABEL KEYS MODE DV SHARDS [CACHE HOT_FRACTION HOT_KEYS]`. Failure verdicts: `poc-notes/record-index-benchmark/failure-suites.txt`.
- All runs used the installed Gradle 8.14.8. The wrapper's 8.14.6 download failed checksum verification on 2026-12-22, and the wrapper was left as is.

---
**AI Disclosure**
- Model: Claude (Anthropic)
- Platform/Tool: Kiro (Kiro Crew)
- Human Oversight: [to be filled by author]
- Prompt Summary: Build a RecordIndexStore seam in the index-dv writers with three stores (Flink keyed state, a Hudi-style sharded file index, and a cached variant), benchmark them at 100k/1M/10M keys with and without a DV pointer plus a cache hit-rate sweep, re-run the failure suites on each, and write this report. The code, every measurement and this report are generated.
