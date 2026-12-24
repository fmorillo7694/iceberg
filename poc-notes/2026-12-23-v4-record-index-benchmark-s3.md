# V4 record-index benchmark on S3: B and C against the local-disk run

**Teardown confirmed:** bucket `fi-v4-index-bench-20261222-2150-0973` (eu-west-3) was emptied (50,982 objects, 2.8 GB) and deleted on 2026-12-23 05:09 CET; `head-bucket` returns 404 and `aws s3 ls` shows no `fi-v4` bucket. Log: `poc-notes/record-index-benchmark/s3/logs/teardown.log` in the branch.

Branch `poc-flink-index-dv-writer`, local only, not pushed, not shared. Commits on top of `9a392a39e`: `288dac83e` S3 harness, `3015073bd` 1M calibration, `1ca7853a8` 10M runs, `945ee4dc1` teardown log. Raw JSON: `poc-notes/record-index-benchmark/s3/results/` (10M) and `.../s3/calibration/` (1M). Follow-up to `2026-12-24-v4-record-index-benchmark.md` (local disk).

## Summary

- **On S3, B without a cache is unusable as the hot path from this setup.** 41 random upserts/s at 10M (A on local state: 68,119/s in the same short-phase setup, 200,481/s in the local report). Every lookup that misses the write buffer is one ranged GET: 50,667 GETs for 50,000 random upserts (1.013 per upsert), median 45 ms, p99 103 ms.
- **The cache decides everything, and it only pays at very high hit rates.** C random upserts/s by measured hit rate: 93 at 52.9%, 481 at 91.1%, 959 at 95.6%, 4,374 at 99.2%. Each point of hit rate removes about 510 GETs per 50,000 upserts (table 4).
- **C does not reach A at any hit rate measured.** At 99.2% C is 15 times slower than A (4,374 vs 68,119/s). A latency model fitted to these runs (below) puts break-even with A at about 99.94% hits for this 45 ms GET, or about 99.4% if a GET costs 5 ms.
- **Clustered upserts do not benefit from the cache.** Keys are hashed to shards, so adjacent keys share no block: the clustered hit rate was 0.002% to 0.08% and every C cell did about 41 upserts/s in that phase, same as B.
- **B keeps its other advantage on S3.** The native savepoint is 362,276 bytes against A's 125,637,931 (10M keys). The index lives in 123.8 MB of files on S3 (12.4 B/key, 10,100,011 entries). The DV pointer adds 5.0 B/key (17.4 vs 12.4) and does not change throughput (43 vs 41/s for B).
- **Cost is small.** A 50k-upsert phase costs about $0.04 (B) in GETs plus egress; 10M random upserts would cost $8.18 for B and $0.52 for C at 99.2% hits (table 3, extrapolated). The whole sweep, smoke and calibration included, is under $1 at list price.

## Setup, and what differs from the local-disk run

- Same in-JVM MiniCluster harness (`DynamicIndexDvBenchmark.recordIndex`), Flink 2.3, parallelism 2, laptop. The table, checkpoints and savepoints stay on local disk. **Only the record index files (B and C) are on S3**, through Iceberg's `S3FileIO` wrapped by `BenchS3FileIO`, which counts every request and the bytes from `Content-Length` with an SDK interceptor. A is unchanged (Flink keyed state).
- The laptop talks to the bucket over the internet. **Region: eu-west-3 (Paris), not us-west-2.** Measured TCP connect from this laptop: us-west-2 172 ms, eu-west-3 23 ms (eu-south-2, 18 ms, is not opted in). Account `985539754032` (non-production), SSE-S3, public access blocked, no versioning.
- A random GET of one 4 KB block took 45 ms at p50 (57.7 ms at p95). A PUT of a 150 KB file took about 110 ms and its `HeadObject` about 43 ms, measured separately.
- **Cells are smaller than the local run, because lookups are serial per subtask at 45 ms:**
  - 50,000 upserts per phase instead of 1,000,000 (`RIB_UPDATES`). Compare rates, not totals. A was re-run with the same cap, which is why its rate (68k/s) is lower than the 200k/s of the local report: 50k upserts is a short window.
  - 100 shards at 10M instead of 1,000. With 1,000 shards the bootstrap wrote about 24,000 small files and the first checkpoint exceeded the 25 min timeout (first B and C attempts failed for this reason, logs in `s3/logs/`).
  - C's hot set is 10,000 keys instead of 100,000. Warming 100,000 keys through a cold cache is 37 minutes of GETs and also hit the checkpoint timeout. The cache (500,000 entries per subtask) still holds the hot set; the hit rate is measured, not set.
  - Compaction now reads a file as one range instead of one GET per 4 KB block, and block and footer reads use bounded range reads (`288dac83e`, `1ca7853a8`). Local behaviour is unchanged.
- One heavy run at a time; `resource_status` posture was AMPLE before the sweep and `df` was checked before each cell (21 to 27 GB free).
- Every cell checked that the table holds exactly 10,000,000 live rows afterwards (all `true`).

## Results

### Table 1. 10M keys on S3 (A local), 50k upserts per phase

| store | DV ptr | hit rate (random) | bootstrap, max subtask (s) | random upserts/s | clustered upserts/s | get p50 / p99 / p99.9 (µs), random | checkpoint p50 / max (ms) | rows ok |
|---|---|---|---|---|---|---|---|---|
| A local | no | n/a | 12.2 | 68,119 | 92,764 | 14.6 / 31.2 / 67.6 | 230 / 513 | True |
| A local | yes | n/a | 11.7 | 62,656 | 110,375 | 16.1 / 42.0 / 92.2 | 311 / 555 | True |
| B S3, no cache | no | n/a | 157.2 | 41 | 41 | 45,088.8 / 102,760.4 / 377,487.4 | 217 / 615,463 | True |
| C S3, natural hits | no | 5.7% | 165.9 | 46 | 43 | 42,991.6 / 90,177.5 / 115,343.4 | 199 / 596,218 | True |
| C S3, hot 50% | no | 52.9% | 160.7 | 93 | 42 | 3.0 / 85,983.2 / 102,760.4 | 214 / 597,256 | True |
| C S3, hot 90% | no | 91.1% | 161.0 | 481 | 42 | 1.4 / 51,380.2 / 90,177.5 | 141 / 599,958 | True |
| C S3, hot 95% | no | 95.6% | 159.7 | 959 | 42 | 0.7 / 47,185.9 / 85,983.2 | 165 / 595,157 | True |
| C S3, hot 99% | no | 99.2% | 201.0 | 4,374 | 40 | 0.5 / 3.5 / 94,371.8 | 125 / 630,492 | True |
| B S3, no cache | yes | n/a | 164.0 | 43 | 41 | 45,088.8 / 94,371.8 / 119,537.7 | 168 / 606,176 | True |
| C S3, hot 90% | yes | 91.1% | 160.7 | 475 | 42 | 0.9 / 51,380.2 / 94,371.8 | 134 / 600,433 | True |

### Table 2. Local disk reference (earlier report, 10M keys, 1M upserts per phase, round 1)

| store | DV ptr | random upserts/s | clustered upserts/s | get p50 / p99 / p99.9 (µs) |
|---|---|---|---|---|
| A | no | 200,481 | 179,211 | 5.5 / 24.1 / 31.2 |
| B | no | 208,550 | 229,095 | 5.0 / 13.6 / 483.3 |
| C (10% hits) | no | 173,882 | 190,512 | 6.0 / 17.9 / 639.0 |
| C (99% hits) | no | 479,616 | 118,623 | 0.8 / 5.2 / 17.9 |
| A | yes | 162,919 | 173,160 | 7.3 / 28.2 / 52.2 |
| B | yes | 208,899 | 230,680 | 5.0 / 15.1 / 450.6 |

### Table 3. S3 requests and cost

GETs and bytes are what the SDK interceptor counted (`BenchS3FileIO`). `HeadObject` is priced as a GET. Cost per 10M upserts scales one phase's requests per upsert to 10M; it is an extrapolation, and excludes the bootstrap (a one-time cost, shown separately).

| store | hit rate | GETs random / clustered (50k each) | GETs per upsert, random | MB received, random | PUTs random | $ per 10M random upserts | $ per 10M clustered upserts | bootstrap $ (PUTs + GETs) |
|---|---|---|---|---|---|---|---|---|
| B S3, no cache | 0% | 50,667 / 51,508 | 1.013 | 206.9 | 400 | 8.18 | 8.26 | 0.022 |
| C S3, natural hits | 5.7% | 47,918 / 51,357 | 0.958 | 195.3 | 400 | 7.76 | 8.17 | 0.022 |
| C S3, hot 50% | 52.9% | 23,981 / 51,601 | 0.480 | 97.5 | 400 | 4.11 | 8.28 | 0.030 |
| C S3, hot 90% | 91.1% | 4,499 / 51,557 | 0.090 | 18.4 | 400 | 1.14 | 8.28 | 0.030 |
| C S3, hot 95% | 95.6% | 2,246 / 51,734 | 0.045 | 9.2 | 400 | 0.80 | 8.29 | 0.030 |
| C S3, hot 99% | 99.2% | 426 / 51,400 | 0.009 | 1.7 | 400 | 0.52 | 8.24 | 0.030 |
| B S3, no cache (DV) | 0% | 50,694 / 51,357 | 1.014 | 207.3 | 400 | 8.19 | 8.25 | 0.026 |
| C S3, hot 90% (DV) | 91.1% | 4,538 / 51,722 | 0.091 | 18.5 | 400 | 1.15 | 8.30 | 0.034 |

Sum of the S3 cells above, requests and egress as run (excluding savepoints): $0.71.

### Table 4. GETs saved by the cache, random phase, against B without a cache

| hit rate | GETs per 50k upserts | saved vs B | saved per extra hit-rate point |
|---|---|---|---|
| 5.7% | 47,918 | 2,749 |  |
| 52.9% | 23,981 | 26,686 | 508 |
| 91.1% | 4,499 | 46,168 | 509 |
| 95.6% | 2,246 | 48,421 | 506 |
| 99.2% | 426 | 50,241 | 510 |

### Figure 1. Lookup latency CDF by cache hit rate (S3, random phase)

<svg xmlns="http://www.w3.org/2000/svg" width="760" height="420" viewBox="0 0 760 420" font-family="sans-serif" font-size="11">
<rect width="760" height="420" fill="white"/>
<text x="330.0" y="16" text-anchor="middle" font-size="13">Lookup latency CDF on S3, random phase, 10M keys (laptop to eu-west-3)</text>
<line x1="70.0" y1="30" x2="70.0" y2="370" stroke="#ddd"/>
<text x="70.0" y="386" text-anchor="middle">0.01 µs</text>
<line x1="135.0" y1="30" x2="135.0" y2="370" stroke="#ddd"/>
<text x="135.0" y="386" text-anchor="middle">0.1 µs</text>
<line x1="200.0" y1="30" x2="200.0" y2="370" stroke="#ddd"/>
<text x="200.0" y="386" text-anchor="middle">1 µs</text>
<line x1="265.0" y1="30" x2="265.0" y2="370" stroke="#ddd"/>
<text x="265.0" y="386" text-anchor="middle">10 µs</text>
<line x1="330.0" y1="30" x2="330.0" y2="370" stroke="#ddd"/>
<text x="330.0" y="386" text-anchor="middle">100 µs</text>
<line x1="395.0" y1="30" x2="395.0" y2="370" stroke="#ddd"/>
<text x="395.0" y="386" text-anchor="middle">1000 µs</text>
<line x1="460.0" y1="30" x2="460.0" y2="370" stroke="#ddd"/>
<text x="460.0" y="386" text-anchor="middle">10000 µs</text>
<line x1="525.0" y1="30" x2="525.0" y2="370" stroke="#ddd"/>
<text x="525.0" y="386" text-anchor="middle">100000 µs</text>
<line x1="590.0" y1="30" x2="590.0" y2="370" stroke="#ddd"/>
<text x="590.0" y="386" text-anchor="middle">1e+06 µs</text>
<line x1="70" y1="370.0" x2="590" y2="370.0" stroke="#ddd"/>
<text x="64" y="374.0" text-anchor="end">0</text>
<line x1="70" y1="285.0" x2="590" y2="285.0" stroke="#ddd"/>
<text x="64" y="289.0" text-anchor="end">0.25</text>
<line x1="70" y1="200.0" x2="590" y2="200.0" stroke="#ddd"/>
<text x="64" y="204.0" text-anchor="end">0.5</text>
<line x1="70" y1="115.0" x2="590" y2="115.0" stroke="#ddd"/>
<text x="64" y="119.0" text-anchor="end">0.75</text>
<line x1="70" y1="64.0" x2="590" y2="64.0" stroke="#ddd"/>
<text x="64" y="68.0" text-anchor="end">0.9</text>
<line x1="70" y1="33.4" x2="590" y2="33.4" stroke="#ddd"/>
<text x="64" y="37.4" text-anchor="end">0.99</text>
<line x1="70" y1="30.0" x2="590" y2="30.0" stroke="#ddd"/>
<text x="64" y="34.0" text-anchor="end">1</text>
<text x="330.0" y="412" text-anchor="middle">get latency (log scale)</text>
<text x="14" y="200.0" transform="rotate(-90 14 200.0)" text-anchor="middle">fraction of lookups at or below</text>
<path d="M495.0,366.6 L496.7,353.0 L498.3,336.0 L499.8,285.0 L502.5,200.0 L505.0,115.0 L507.3,64.0 L509.5,47.0 L525.8,33.4 L534.2,31.7 L562.5,30.3 L569.2,30.0" fill="none" stroke="#1f77b4" stroke-width="2"/>
<line x1="600" y1="44" x2="620" y2="44" stroke="#1f77b4" stroke-width="2"/>
<text x="626" y="48">B no cache</text>
<path d="M204.8,366.6 L236.5,353.0 L496.7,336.0 L499.8,285.0 L501.2,200.0 L503.8,115.0 L506.2,64.0 L507.3,47.0 L522.1,33.4 L523.4,31.7 L529.0,30.3 L535.8,30.0" fill="none" stroke="#ff7f0e" stroke-width="2"/>
<line x1="600" y1="62" x2="620" y2="62" stroke="#ff7f0e" stroke-width="2"/>
<text x="626" y="66">C natural hits</text>
<path d="M177.8,366.6 L186.7,353.0 L190.7,336.0 L203.2,285.0 L231.1,200.0 L501.2,115.0 L503.8,64.0 L505.0,47.0 L520.7,33.4 L522.1,31.7 L525.8,30.3 L534.2,30.0" fill="none" stroke="#2ca02c" stroke-width="2"/>
<line x1="600" y1="80" x2="620" y2="80" stroke="#2ca02c" stroke-width="2"/>
<text x="626" y="84">C hot 50%</text>
<path d="M185.2,366.6 L193.1,353.0 L196.4,336.0 L201.5,285.0 L210.3,200.0 L222.8,115.0 L246.8,64.0 L501.2,47.0 L506.2,33.4 L508.4,31.7 L522.1,30.3 L530.0,30.0" fill="none" stroke="#d62728" stroke-width="2"/>
<line x1="600" y1="98" x2="620" y2="98" stroke="#d62728" stroke-width="2"/>
<text x="626" y="102">C hot 90%</text>
<path d="M156.2,366.6 L168.5,353.0 L175.8,336.0 L180.7,285.0 L190.7,200.0 L200.2,115.0 L211.5,64.0 L233.4,47.0 L503.8,33.4 L505.0,31.7 L520.7,30.3 L524.6,30.0" fill="none" stroke="#9467bd" stroke-width="2"/>
<line x1="600" y1="116" x2="620" y2="116" stroke="#9467bd" stroke-width="2"/>
<text x="626" y="120">C hot 95%</text>
<path d="M129.4,366.6 L156.2,353.0 L165.6,336.0 L172.4,285.0 L180.7,200.0 L190.7,115.0 L200.2,64.0 L206.3,47.0 L235.5,33.4 L501.2,31.7 L523.4,30.3 L529.0,30.0" fill="none" stroke="#8c564b" stroke-width="2"/>
<line x1="600" y1="134" x2="620" y2="134" stroke="#8c564b" stroke-width="2"/>
<text x="626" y="138">C hot 99%</text>
</svg>

## Cost, GET savings and the model

- **$ per 10M-upsert run** is in table 3, scaled from one 50k phase (requests plus internet egress at $0.09/GB; the laptop is outside AWS). B costs $8.18 per 10M random upserts, C $4.11 at 53% hits, $1.14 at 91%, $0.52 at 99%. Clustered upserts cost $8.2 to $8.3 for every store, because the cache does not hit. Prices, eu-west-3 list: GET and HEAD $0.0042 per 10,000, PUT $0.0053 per 1,000, egress $0.09/GB, from the AWS Price List API. The bootstrap is a one-time $0.02 to $0.03 per index (2,300 PUTs, 235 MB sent; the final index is 124 MB, so compaction rewrites about half again).
- **GETs saved per hit-rate step** (table 4): about 510 per 50,000 upserts per percentage point, linear, as expected when a miss costs one GET (1.013 GETs per upsert without a cache). Going from 91% to 99% saves 4,073 GETs per 50,000 upserts.
- **Latency model.** One serial lookup costs 48.8 ms per subtask on a miss (B: 2 subtasks / 41 per s) and about 1 µs on a hit. Predicted C rates from the measured hit rates: 87, 462, 928 and 4,858 per second against 93, 481, 959 and 4,374 measured. The model is within 11%. Setting `(1 - h) * t_miss = ` A's per-lookup time (2 / 68,119 s per subtask) gives break-even hit rates of **99.94% at 48.8 ms, 99.41% at 5 ms, 98.53% at 2 ms** per miss. The 5 ms and 2 ms rows are not measured; they show the sensitivity to where the writer runs relative to the bucket.

## Takeaways

- **Where C becomes competitive with A:** not within the range measured. At 99.2% hits C does 4,374 upserts/s against 68,119. Reaching A takes about 99.4% hits at 5 ms per GET and about 99.94% at the 45 ms seen here. That is a workload that rewrites a small hot set almost exclusively, which is not what CDC upserts over a large table usually look like.
- **Where B without a cache is unusable:** everywhere a writer needs more than about 40 upserts/s per two subtasks from this distance. It is 1.013 GETs and 4 KB of egress per upsert, serial, so throughput is the inverse of the round trip. Same-region compute would be several times faster per lookup, but that was not measured here.
- **Does B with a cache still beat A for the shared-primitive use case?** On throughput, no: A is 15 to 1,600 times faster on every cell. B's case is not speed. It removes the index from Flink state (savepoint 362 KB against 126 MB at 10M), and it is a file set another engine could read. Whether that is worth a hit-rate-dependent slowdown is a design question for the dev@ discussion; this run shows the price on a remote store and that a local block cache or a lookup that batches GETs would be needed to make B viable at all.
- **Checkpoints on S3:** p50 125 to 217 ms like local, but the maximum is 595 to 630 s in every cell. That is the barrier waiting behind a batch of 25,000 serial lookups (25,000 x 48.8 ms / 2 = 610 s), not a PUT cost. The cost of the index writes themselves is the snapshot time: p99 8.5 to 9.9 s per store flush on S3 against 512 ms local. Bootstrap went from 11 to 13 s locally to 157 to 201 s.

## Caveats

- **Cold-cache window.** C starts cold. The first lookups of the hot set miss (11,841 GETs in the bootstrap and warm phase for C at 99% hits, against 1,866 for B). The measured hit rates are after that warm-up; a restart or a TTL expiry (10 min) brings the window back.
- **S3 request-rate limits.** The sweep issued at most about 50 requests per second against one prefix tree, far below the S3 limits (3,500 PUT and 5,500 GET per second per prefix). No throttling or 5xx was seen in the logs. A real job at 100 times this rate could hit limits and would need to spread shards over prefixes.
- **Bucket location and network.** The numbers include 23 ms of round trip from a laptop on the public internet to eu-west-3, and the SDK's TLS and connection costs. They overstate what compute in the same region would see and are not a measurement of that case. The model rows at 5 and 2 ms are projections.
- **Short phases.** 50,000 upserts per phase: p99.9 rests on 50 samples, and A's 68k/s is about a third of its rate over a 1M-upsert phase. Single run per cell, no second round (the local report shows two rounds within 4%).
- **Scope.** The failure suite was not re-run on S3. Only record-index files moved to S3; data files, DVs and metadata stayed local. Table and shard count differ from the local run (100 vs 1,000), which changes B's file count but not its one-GET-per-miss behaviour.
- **Billing.** Costs are computed from counted requests and list prices, not from the account's bill, which lags.
