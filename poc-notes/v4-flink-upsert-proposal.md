# V4 Flink sink: an upsert path without equality deletes

Status: draft for discussion. Updated 2026-12-24 with results from three benchmarks
(`poc-notes/2026-12-24-v4-record-index-benchmark.md` on local disk,
`poc-notes/2026-12-23-v4-record-index-benchmark-s3.md` on S3,
`poc-notes/2026-12-23-v4-record-index-hybrid-100m.md` at 100M on EC2).

## Problem

Iceberg v4 forbids writing new equality deletes. Equality deletes carried
over from a v2 or v3 ancestor are still readable, but a v4 commit may not add
one. Flink's upsert sink is the only writer that still depends on them: on
every upsert, it emits an equality delete for each key it cannot find in the
current writer's in-checkpoint map. On a v4 table that path has nowhere to
go.

Two guard PRs are open to stop the damage: #18993 makes the core library
refuse to add new equality deletes to a v4 table, and #18994 makes the Flink
sinks refuse to run in upsert mode against a v4 table. Together they prevent
incorrect v4 writes; they do not give Flink an upsert path. This proposal
describes one.

## Proposal

Keep the upsert decision in Flink, at write time, and emit deletion vectors
(DVs) directly. The key index that drives it is split in two: a local
performance cache that Flink reads from, and a shared record index on the
table that Flink writes through at every commit.

For each table, the sink keeps a full key index in Flink keyed state. The
index holds, for every primary key the sink has ever written, the current
location of that row: a data file and a row position inside it. On an
upsert for key K, the sink looks up K locally; if K is known, it retires the
old position by adding it to the DV of that data file, then writes the new
row and records its new location. A delete retires the position without a
new row. The commit output is data files plus one DV per touched file.

At `snapshotState`, the sink also flushes the index delta for the committed
checkpoint to the table's record index, as part of the same Iceberg
snapshot. The shared index is authoritative for other engines; the local
state is a Flink-local cache of it. A cold Flink job restores from the
record index; a Spark MERGE or Trino DELETE reads it directly to resolve
keys to (file, position) under the same snapshot.

```mermaid
flowchart LR
  IN[upsert rows] --> KB[partition by primary key]
  KB --> W["writer: look up key in local index;<br/>retire old position as a DV position;<br/>write new row; update local index"]
  W --> DF[data files]
  W --> DV[deletion vectors]
  W --> SI[record index delta]
  DF --> C["committer: merge new DVs with<br/>each file's live DV; write index delta;<br/>commit atomically"]
  DV --> C
  SI --> C
  C --> T[(iceberg table: data + DVs + record index, no equality deletes)]
```

The local index is populated on first use. On a cold start the sink reads
the record index once and loads every owned key; on restart from a
checkpoint it reloads the saved state. When compaction has moved rows since
the last barrier, the sink applies the resulting file delta to the index
before its next commit, and the committer rebases any already-emitted DVs
to the new file locations.

## Why the write-through split

Three benchmarks measured the alternatives. The full tables are in the
companion reports; the summary that shapes this proposal:

- **A pure Flink-state index (what an earlier draft proposed).** Works, but
  gives other engines nothing. 200k random upserts/s at 10M on a laptop;
  9.7k/s at 100M on EC2 (same machine as the hybrid numbers below). Native
  savepoint 125 MB at 10M, 1.33 GB at 100M.
- **A shared index read directly on the hot path, with an in-engine cache.**
  Does not keep up on S3. At 100M with same-region reads (23 ms p50 GET),
  an LRU cache holding 10 % of keys got 87.6 % hits on Zipfian traffic,
  which gives one serial GET per miss and caps the subtask at the GET rate.
  A model that assigns every miss one serial GET predicts every measured
  cell within 14 %. Matching local-state throughput needs a 99.94 % hit
  rate at 45 ms GETs, about 99.4 % at 5 ms GETs; LRU does not reach that at
  any cache size below the whole key set.
- **Full Flink state plus write-through to the shared index** (this
  proposal). At 100M, 13,835 random upserts/s on Zipfian traffic with zero
  S3 reads on the hot path, against 9,665/s for A on the same machine, and
  a 1.48 GB savepoint against A's 1.33 GB (~11 % overhead for the
  write-through bookkeeping). The commit flush writes 2,000 PUTs plus
  2,000 HEADs per full flush on 1,000 shards and parallelism 2; at list
  price in `eu-west-3` that is about $0.011 per commit, and about $460 per
  month per writer job at one commit per minute.

The cost of write-through is at commit, not on the hot path. On uniform
traffic that commit flush ran inside the timed window and brought H1 down
to 1,881 upserts/s. The honest inference from the snapshot p99 (37.6 s on
the uniform cell) is that the single blocking flush landed in the measured
50k upserts; it was not isolated, so the number is a lower bound. Writers
with uniform access over very large key spaces should expect a throughput
tax proportional to the index-file count times the PUT latency. Hot-key
workloads, which are what upserts into a v4 table typically look like,
do not pay it.

### Fallback: bounded local cache instead of full state

When a Flink job genuinely cannot hold the full state (very large key
spaces, memory-constrained TMs), the same architecture drops to a bounded
TTL+size cache in Flink state in place of A, still writing through to the
shared index at commit. Reads miss into the shared index through one
ranged GET. Throughput is bounded by miss rate: at 100M Zipf(1.0), an LRU
cache of 10 %, 1 % and 0.1 % of keys converged to 87.6 %, 74.8 % and
51.8 % hits, giving 610, 302 and 155 upserts/s on the same machine. That
is the tradeoff: pick the memory ceiling, read the throughput off the hit
rate. The writer offers both modes behind one config.

The idea of embedding the current DV offset in each index entry was
explored and rejected for V3 DVs: a row's offset in a DV equals its
position, which the entry already carries. It costs 5 to 7 bytes per key
and buys nothing. If V4 ever ships a non-positional DV encoding the question
is open.

## Scope of the first version

One thing at a time.

- The ordinary single-table sink only.
- V3 tables only. Once this ships on v3, the same writer is what can later
  target v4.
- Aligned checkpoints only. The sink refuses to start when unaligned
  checkpoints are enabled and explains why.
- Compaction runs inside the same Flink job. External compactors on these
  tables are not supported in v1.
- When Flink state is older than the table's current head, the sink fails
  fast on restore with a message that names the drifted snapshot and tells
  the user to restart without state.
- The shared record index is mandatory in v1, with an on-table layout
  aligned with pvary's #16961 once that stabilises. The reference
  implementation in the POC uses custom files; the proposal is to ship
  behind a flag and match the spec on arrival.

## Out of scope for v1 (planned, later)

- Unaligned checkpoints.
- The dynamic, multi-table sink.
- External compactors sharing the same table.
- Readers in Spark and Trino of the shared index. The POC validates the
  write side only.
- Matching restored commits to a Flink job by the table UUID rather than by
  the sink's own identifiers.

## Correctness and failure behaviour

The design has been exercised against 31 crash and restore scenarios
covering normal failover, stale restores, cancel-and-restore, savepoint
rescale, external compaction interleavings, and snapshot expiry. Every
scenario either ends with the correct rows or fails loudly at restore with
a message that names the drifted snapshot. No scenario produced a silently
wrong table. The hybrid variant was validated on the same suite.

Two commit-level properties keep the writer safe under concurrency. Every
commit merges new DVs and the index delta with the table's live state at
the current head, so two writers touching the same file do not clobber each
other, and a commit that lost a race (typically against a compaction) is
retried after adjusting its view of the table. Starvation by
faster-than-sink external rewrites is why external compaction is out of
scope for v1 -- running it in the same job sidesteps the race.

## Open questions

1. Is per-job in-job compaction an acceptable constraint for v1, or do
   reviewers want a story for external compactors in the first version?
2. When this writer lands on v3 behind a flag, should the default be off,
   opt-in per table, or on by default?
3. Does the shared record index layout want to align with #16961 exactly,
   or are there reasons the per-commit index delta differs from pvary's
   spec (which requires disjoint region files per extract; our POC writes
   one delta file per shard per commit, which is a different shape).

## Plan: small PRs in order

1. Land the two guard PRs so v4 cannot be written incorrectly today
   (#18993, #18994).
2. Add a v3, single-table, aligned-checkpoint, in-job-compaction DV upsert
   writer behind a flag, with full local state and no write-through yet.
3. Add the write-through to the shared record index at commit, behind a
   sub-flag; align the on-table layout with #16961 when ready.
4. Allow the same writer on v4 and require it there.
5. Add the bounded-cache fallback mode for large key spaces.
6. Lift the aligned-checkpoint restriction.
7. Extend to the dynamic, multi-table sink.

## Measurement caveats (what the numbers are and are not)

All numbers in this proposal are from a single in-JVM Flink MiniCluster at
parallelism 2, laptop or single r6i.xlarge in `eu-west-3`. The S3 reads
came through an interface VPC endpoint, which gave 23 ms p50 GETs for 4 KB
ranged reads; we did not measure against a plain regional endpoint. No
real Spark or Trino client read the shared index in these runs, only a
model that treats a miss as one serial GET. The measured 100M cells used
50 k upserts per phase and 1,000 shards; larger upsert counts per phase
would amortise the commit flush differently. Full matrices and the
per-cell JSON live under `poc-notes/record-index-benchmark/` in this
branch.
