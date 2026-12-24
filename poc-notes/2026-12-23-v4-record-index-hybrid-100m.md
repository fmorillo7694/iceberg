# V4 record index: hybrid write-through at 100M keys (EC2, same-region S3)

**Teardown confirmed (2026-12-24 00:00 CET):** instance `i-03c1a9827beb9afa9` terminated (the first attempt, `i-0895b98b854ee8803`, was terminated earlier on 2026-12-23); VPC endpoints `vpce-0146842370033570b`, `vpce-0700ce6267857d6be`, `vpce-004edc385e2c59d9b` (ssm, ssmmessages, ec2messages) and `vpce-00e4e207fd570109c` (S3 gateway) deleted; security groups `sg-0591f34cb6d7c0eda` (endpoints) and `sg-043a40358aebb8466` (instance) deleted; instance profile and role `fi-v4-bench-ec2-role-20261223-0913` deleted (`NoSuchEntity`); bucket `fi-v4-hybrid-bench-20261223-0911-62ce` emptied (472,321 objects, 44.1 GB) and deleted, `head-bucket` returns 404.

Branch `poc-flink-index-dv-writer`, local only, not pushed. Commits on top of `945ee4dc1`: `c9587cbda` harness (write-through store, Zipfian generator, scale knobs), `f35cda838` 10M validation, `16bee0c1e` 100M reference runs, `57c9be774` 100M hybrid runs. Raw JSON and logs: `poc-notes/record-index-benchmark/hybrid/` in the branch. Follow-up to `2026-12-24-v4-record-index-benchmark.md` (local disk, 10M) and `2026-12-23-v4-record-index-benchmark-s3.md` (laptop to S3, 10M).

## Summary

- **H1 (full Flink state, write-through to B at commit) keeps A's read path and gives other engines a shared index.** At 100M, H1 did 13,835 random upserts/s on Zipfian keys and 1,881/s on uniform keys, with zero GETs. It wrote the index to S3: 1.35 GB in files, 13.5 B/key, 100.1M entries.
- **The cost of H1 is at commit, and it is blocking.** Flushing the dirty shards ran inside `snapshotState`: p50 5 ms, p99 37.6 s at 1,000 shards and parallelism 2 (2,000 PUTs plus 2,000 HEADs per full flush). The uniform H1 rate (1,881/s against A's 9,665/s) most likely holds one such flush inside the timed window. That is an inference from the snapshot p99 and the drain time, not a measured split.
- **H2 (bounded cache over B, write-through) does not replace local state at 100M.** On Zipfian keys (α = 1.0), H2 reached:
  - 610/s at a cache of 10% of keys (87.6% hits);
  - 302/s at 1% (74.8%);
  - 155/s at 0.1% (51.8%).
  On uniform keys it reached 73 to 83/s at every cache size, the same as B. H1 is 23 times faster than the best H2 cell.
- **Throughput follows the miss rate.** One miss is one serial ranged GET at about 23 ms p50, from EC2 in the bucket's region. Two subtasks therefore do about 85 misses/s, and the model rate = 85 / (1 − hit rate) is within 14% of every H2 cell. Matching H1's Zipfian rate needs a 99.4% hit rate. An LRU cache of 10% of 100M keys converges to 82.8% under Zipf(1.0), so no cache size short of all keys reaches it.
- **A same-region GET is 23 ms, not 2 to 5 ms.** The GET p50 is 22.5 to 23.6 ms from EC2, against 45 ms from the laptop. That is twice as fast, and B at 10M went from 41/s to 93/s. The 2 to 5 ms expected in the task did not show up for 4 KB ranged GETs on S3 Standard.
- **Full state at 100M:**
  - A's native savepoint is 1.33 GB (13.3 B/key) and H1's is 1.48 GB.
  - B and H2 keep 1.5 to 3.1 MB in Flink state.
  - Bootstrap took 213 s for A and 897 to 1,234 s for the S3 variants, which upload 2.4 GB of index (23,000 PUTs).

## Setup

- **Runner.** EC2 `r6i.xlarge` (4 vCPU, 32 GB), Amazon Linux 2023, Corretto 17, in eu-west-3a. The index bucket is in the same region (SSE-S3, public access blocked).
- **Network.** The instance had no internet egress, although the default VPC has an IGW route and the instance had a public IP. SSM registered only after interface endpoints for ssm, ssmmessages and ec2messages were added, plus an S3 gateway endpoint. Gradle ran offline from a copy of the laptop's dependency cache shipped through the bucket.
- **Harness.** Same in-JVM harness as before (`DynamicIndexDvBenchmark.recordIndex`): Flink 2.3 MiniCluster, parallelism 2, RocksDB with incremental checkpoints and 1 GB managed memory, test JVM heap 20 GB. The table, checkpoints and savepoints are on the instance's EBS. Only the record index files are on S3, counted by `BenchS3FileIO`.
- **Cells.**
  - 100M keys, 1,000 shards, 50,000 upserts per phase (random, then clustered), checkpoint timeout 60 min, index write buffer 5M entries.
  - The 10M cells use 100 shards.
  - H2 cache sizes are per subtask: 5M, 500k and 50k entries, so 10M, 1M and 100k in total, or 10%, 1% and 0.1% of 100M. TTL is off (0), so entries leave only by LRU eviction.
  - Zipfian H2 cells first run 100,000 Zipfian upserts as a warm phase. Uniform cells skip it, because warming cannot change a uniform hit rate.
- **Variants.**
  - H1 = `index-dv-write-through`: `FlinkKeyedStateStore` for reads, every put and remove mirrored to `MockHFileStore` on S3, flushed in the same `snapshotState`.
  - H2 = `iceberg-record-index-cached`: `CachedRecordIndexStore` over `MockHFileStore`. It reads through on a miss and writes through on every put.
  - A = `index-dv` (local only). B = `iceberg-record-index` (no cache).
- **Correctness.** All 20 cells ended with exactly the expected number of live rows (`rowsOk` true).
- **Reruns.** Four 100M H2 cells first hit the test's 1 h JUnit timeout, and the 1 h figure is exact for each of them. They were rerun with a 3 h timeout, and the reruns are the numbers below. The 10M H2 cells were rerun with TTL off: the first runs used the default 10 min TTL, which expired the bootstrap-filled cache, and they are kept in `hybrid/ec2/ttl600/`.

## Results

### Table 1. 100M keys, 50k upserts per phase

| cell | cache (share of keys) | dist | hit rate | random upserts/s | clustered upserts/s | get p50 / p99 (ms) | bootstrap max subtask (s) | checkpoint p50 / max (s) | savepoint (MB) | index files (MB) | heap after GC (MB) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A local (ceiling) | n/a | uniform | n/a | 9,665 | 14,188 | 0.08 / 0.4 | 213 | 0.01 / 3.4 | 1,269 | 0 | 191 |
| B S3 (floor) | none | uniform | n/a | 76 | 82 | 23.6 / 73.4 | 918 | 0.04 / 387 | 2.9 | 1,292 | 603 |
| H1 | full state | uniform | n/a | 1,881 | 1,874 | 0.05 / 5.4 | 1,148 | 0.04 / 54 | 1,414 | 1,292 | 612 |
| H1 | full state | zipf | n/a | 13,835 | 5,021 | 0.01 / 3.2 | 1,091 | 0.05 / 43 | 1,413 | 1,292 | 562 |
| H2 | 10% | zipf | 87.6% | 610 | 75 | 0.00 / 38.8 | 1,234 | 0.01 / 686 | 1.5 | 1,296 | 2,256 |
| H2 | 1% | zipf | 74.8% | 302 | 76 | 0.00 / 49.3 | 898 | 0.02 / 654 | 1.5 | 1,296 | 760 |
| H2 | 0.1% | zipf | 51.8% | 155 | 73 | 0.00 / 66.1 | 906 | 0.02 / 669 | 1.5 | 1,296 | 699 |
| H2 | 10% | uniform | 10.1% | 83 | 82 | 22.5 / 86.0 | 1,219 | 0.04 / 369 | 2.9 | 1,292 | 2,230 |
| H2 | 1% | uniform | 1.0% | 74 | 82 | 23.6 / 86.0 | 1,020 | 0.04 / 409 | 3.0 | 1,292 | 807 |
| H2 | 0.1% | uniform | 0.1% | 73 | 83 | 23.6 / 90.2 | 957 | 0.03 / 415 | 3.0 | 1,292 | 705 |

The checkpoint max is the first checkpoint after bootstrap, which uploads the whole index. The clustered phase does not hit the cache, because keys hash to shards; every H2 cell did about 75 to 83/s there, the same as B.

### Table 2. 10M vs 100M

10M rows are from this EC2 run unless marked; 100 shards at 10M, 1,000 at 100M.

| cell | 10M random/s | 100M random/s | 10M vs 100M |
|---|---|---|---|
| H1 uniform | 26,301 | 1,881 | 14x lower (commit flush in window, see summary) |
| H1 zipf | 29,850 | 13,835 | 2.2x lower |
| H2 10% cache, uniform | 93 (hit 10.0%) | 83 (hit 10.1%) | flat: GET-bound |
| H2 10% cache, zipf | 161 (hit 48.6%, no warm phase, TTL off) | 610 (hit 87.6%, 100k warm) | not comparable: config differs |
| B (no cache) | 41 (laptop, 45 ms GET) | 76 (EC2, 23.6 ms GET) | host differs |
| A local | 68,119 (laptop, 50k phase) | 9,665 (EC2) | host differs |

What changes from 10M to 100M:
- **Bootstrap.** 33 to 40 s at 10M against 900 to 1,230 s at 100M for the S3 variants. A took 213 s at 100M.
- **Full-flush cost.** It grows with the shard count: 300 files per full flush at 10M against 2,000 at 100M.
- **Index bytes per key.** 12.3 B/key at 10M without a DV pointer and 13.5 B/key at 100M.
- **H1 at 10M without vs with the DV pointer.** The pointer added 4.9 B/key (172.6 vs 122.8 MB of index files) and cost little throughput: 26,301 → 20,416/s uniform and 29,850 → 26,385/s Zipfian.

### Table 3. Hit rate by cache size, 100M keys, Zipf(α = 1.0)

| cache (share of keys) | measured hit rate | converged LRU, simulated | model upserts/s, 85 / (1 − hit) | measured upserts/s |
|---|---|---|---|---|
| 0.1% (100k) | 51.8% | 53.4% | 176 | 155 |
| 1% (1M) | 74.8% | 67.6% | 337 | 302 |
| 10% (10M) | 87.6% | 82.8% | 685 | 610 |
| needed for H1 zipf (13,835/s) | 99.4% | n/a | 13,835 | n/a |

- **Measured vs simulated.** The measured hit rate is over the 50k random upserts after a 100k warm phase, and the bootstrap also fills the cache, since every bootstrap put lands in it. At 1% and 10% the measured rate sits above the converged LRU rate from `LruHitRateSimulation`. That simulation replays 10x the cache size in warm-up, then 5M samples, so treat the simulated column as the steady state.
- **Which cache size is enough for Zipfian traffic?** None, if "enough" means matching local state. Each 10x of cache adds about 15 points of hit rate under Zipf(1.0) over 100M keys (53 → 68 → 83%), and the miss rate still bounds throughput at about 85 misses/s.
- **Memory.** A 10% cache costs 2.2 GB of heap for 10M entries, about 220 B/entry in `LinkedHashMap`.

### Table 4. Write amplification and cost at commit

| item | measured |
|---|---|
| PUTs per 50k-upsert phase (2 checkpoints with dirty shards) | 4,000 PUTs + 4,000 HEADs at 1,000 shards x 2 subtasks; 400 + 400 at 100 shards (10M) |
| PUTs per upsert | 0.08 (1,000 shards); 0.008 (100 shards) |
| PUTs per commit, full flush | number of dirty shard files: up to shards x parallelism (2,000 here), not the upsert count |
| bytes per commit, random phase | about 1 MB of delta files per phase for H1 and B; 607 to 648 MB for H2 zipf (shard compaction after more than 8 delta files, which the warm phase triggers) |
| bootstrap | 23,000 PUTs, 2.4 GB written, 945 MB read back for compaction, for 1.29 GB of live index |
| commit flush blocking the writer | `snapshotState` p99 37.6 s (H1 uniform), 39.7 s (H1 zipf, B); p50 5 to 11 ms |

- **Cost model.** List prices for eu-west-3: PUT $0.0053 and GET $0.00042 per 1,000 requests.
  - A full flush at 2,000 dirty files is 2,000 PUTs plus 2,000 HEADs, about $0.011 per commit.
  - At one commit per minute that is $15 per day, about $460 per month, per writer job of parallelism 2. At 100 shards it is a tenth of that.
  - The PUT cost scales with shards x parallelism x commit frequency, not with upserts. A write-through writer should flush only dirty shards (it does), and wants few shards per subtask.
- **Reads.** A miss costs one GET, $0.42 per million misses.
- **Sweep total**, at list price:
  - 1.44M GETs ($0.60) and 0.64M PUT/HEAD ($3.41);
  - 28 GB sent and 17 GB received, which is free inside the region over the gateway endpoint;
  - about 15 h of `r6i.xlarge` (about $4.70) and 3 interface endpoints for about 15 h (about $0.50).
  - That is under $10, against the $75 cap.

### Full-A savepoint at 100M

- **A.** The native savepoint is 1,330,574,974 bytes (13.3 B/key), taken in the job after the upsert phases.
- **H1.** 1,482,777,891 bytes, because it also keeps the full keyed state. H1 adds the same index again on S3: 1,354,333,474 bytes of files.
- **B and H2.** 1.5 to 3.1 MB of Flink state (the list of index files).
- **Incremental checkpoints.** A full-state writer pays the 1.3 GB in its savepoint and on every restore that is not local. With incremental checkpoints the steady-state cost per checkpoint is small: max incremental 205 to 335 MB for H1 over the run, 14 to 51 ms p50.

## Takeaway on the hybrid architecture

- **H1 is the variant that works at 100M.** Local state is the read path, and the shared index is a persistence and coordination layer written at commit. It costs:
  - a full-size savepoint (1.4 GB at 100M);
  - a bootstrap about 5 times longer than A, from the initial index upload;
  - a synchronous flush at commit, up to tens of seconds at 1,000 shards.
  The first fix is to make the flush asynchronous: write the delta files after the barrier and commit them with the Iceberg snapshot. A shard count sized to the subtask (tens, not hundreds) cuts both the PUT bill and the flush time.
- **Bounded cache plus write-through (H2) does not replace A or C at any scale measured.** With serial lookups it is bounded by GET latency: 85 misses/s at 23 ms for parallelism 2. Under Zipf(1.0) the hit rate an LRU can reach over 100M keys tops out well below the 99.4% that parity needs.
- **What would change that:** batched or parallel lookups per checkpoint (an async lookup operator), a lower-latency store (S3 Express One Zone, not measured here), or a much more skewed key distribution. Until then, H2 suits writers whose state does not fit locally and whose throughput target is in the hundreds of upserts per second.

## Caveats

- **One host, one engine, in-JVM.** One `r6i.xlarge`, an in-JVM MiniCluster, parallelism 2, one engine writing. No second engine read the shared index, so "authoritative for other engines" is by construction, not tested.
- **B is a stand-in.** It is the POC's LSM-style sharded file store, not the #16961 Parquet region layout.
- **Short phases.** 50k upserts per phase, one run per cell, no repeats. A 20 to 40 s commit flush that lands inside or outside a phase moves its rate several-fold (H1 uniform vs zipf).
- **No 100M A Zipfian cell and no 100M H1 DV-pointer cell.** The DV pointer was measured at 10M only.
- **Hit rates are not fully converged.** The H2 Zipfian hit rates come from a cache filled by bootstrap and a 100k-upsert warm phase. Table 3 gives the converged LRU rates for comparison.
- **H1 uniform vs A uniform.** The 1,881 vs 9,665/s gap is explained by the commit flush only by inference (snapshot p99 37.6 s; drain 26.6 s against about 5 s expected). It was not isolated with a run that excludes the flush.
- **Earlier reports.** The laptop numbers in the earlier reports were from a different host, and only B and A ratios carry over.
