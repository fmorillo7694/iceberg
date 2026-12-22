/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.flink.sink.recordindex;

import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * POC: process-wide counters and latency histograms of the record index stores, read by in-JVM
 * benchmarks. Not Flink metrics.
 */
public final class RecordIndexMetrics {
  public static final Histogram GET_NANOS = new Histogram();
  public static final Histogram PUT_NANOS = new Histogram();
  public static final Histogram SNAPSHOT_NANOS = new Histogram();

  public static final LongAdder GETS = new LongAdder();
  public static final LongAdder FOUND = new LongAdder();
  public static final LongAdder CACHE_HITS = new LongAdder();
  public static final LongAdder CACHE_MISSES = new LongAdder();
  public static final LongAdder BUFFER_HITS = new LongAdder();
  public static final LongAdder FILES_PROBED = new LongAdder();
  public static final LongAdder BLOOM_SKIPS = new LongAdder();
  public static final LongAdder BLOCK_READS = new LongAdder();
  public static final LongAdder BLOCK_READ_BYTES = new LongAdder();
  public static final LongAdder FILES_WRITTEN = new LongAdder();
  public static final LongAdder BYTES_WRITTEN = new LongAdder();
  public static final LongAdder COMPACTIONS = new LongAdder();
  public static final LongAdder SPEC_REWRITE_BYTES = new LongAdder();

  private static final ConcurrentMap<Object, Long> PERSISTED_BYTES = Maps.newConcurrentMap();
  private static final ConcurrentMap<Object, Long> LIVE_ENTRIES = Maps.newConcurrentMap();

  private RecordIndexMetrics() {}

  public static void reset() {
    GET_NANOS.reset();
    PUT_NANOS.reset();
    SNAPSHOT_NANOS.reset();
    for (LongAdder adder :
        new LongAdder[] {
          GETS,
          FOUND,
          CACHE_HITS,
          CACHE_MISSES,
          BUFFER_HITS,
          FILES_PROBED,
          BLOOM_SKIPS,
          BLOCK_READS,
          BLOCK_READ_BYTES,
          FILES_WRITTEN,
          BYTES_WRITTEN,
          COMPACTIONS,
          SPEC_REWRITE_BYTES
        }) {
      adder.reset();
    }
  }

  /** Forgets the per-store sizes, for a new job. */
  public static void resetStores() {
    PERSISTED_BYTES.clear();
    LIVE_ENTRIES.clear();
  }

  static void reportStore(Object store, long bytes, long entries) {
    PERSISTED_BYTES.put(store, bytes);
    LIVE_ENTRIES.put(store, entries);
  }

  /** Sum over open stores of the bytes in their live files. */
  public static long persistedBytes() {
    return PERSISTED_BYTES.values().stream().mapToLong(Long::longValue).sum();
  }

  /** Sum over open stores of the entries in their live files, tombstones and shadowed included. */
  public static long persistedEntries() {
    return LIVE_ENTRIES.values().stream().mapToLong(Long::longValue).sum();
  }

  /** Counters as a map, for a benchmark report. */
  public static Map<String, Long> counters() {
    Map<String, Long> counters = Maps.newLinkedHashMap();
    counters.put("gets", GETS.sum());
    counters.put("found", FOUND.sum());
    counters.put("cacheHits", CACHE_HITS.sum());
    counters.put("cacheMisses", CACHE_MISSES.sum());
    counters.put("bufferHits", BUFFER_HITS.sum());
    counters.put("filesProbed", FILES_PROBED.sum());
    counters.put("bloomSkips", BLOOM_SKIPS.sum());
    counters.put("blockReads", BLOCK_READS.sum());
    counters.put("blockReadBytes", BLOCK_READ_BYTES.sum());
    counters.put("filesWritten", FILES_WRITTEN.sum());
    counters.put("bytesWritten", BYTES_WRITTEN.sum());
    counters.put("compactions", COMPACTIONS.sum());
    counters.put("specRewriteBytes", SPEC_REWRITE_BYTES.sum());
    return counters;
  }

  /**
   * A log-linear histogram of non-negative values: 16 sub-buckets per power of two, so a percentile
   * is within about 6% of the recorded value.
   */
  public static final class Histogram {
    private static final int SUB_BITS = 4;
    private static final int SUBS = 1 << SUB_BITS;
    private final AtomicLongArray counts = new AtomicLongArray(64 * SUBS);

    public void record(long value) {
      counts.incrementAndGet(bucket(Math.max(0, value)));
    }

    public void reset() {
      for (int i = 0; i < counts.length(); i++) {
        counts.set(i, 0);
      }
    }

    public long count() {
      long total = 0;
      for (int i = 0; i < counts.length(); i++) {
        total += counts.get(i);
      }

      return total;
    }

    /**
     * Returns the value at a quantile.
     *
     * @param quantile between 0 and 1
     * @return the midpoint of the bucket holding the quantile, or -1 when empty
     */
    public long percentile(double quantile) {
      long total = count();
      if (total == 0) {
        return -1;
      }

      long rank = (long) Math.ceil(quantile * total);
      long seen = 0;
      for (int i = 0; i < counts.length(); i++) {
        seen += counts.get(i);
        if (seen >= Math.max(1, rank)) {
          return midpoint(i);
        }
      }

      return midpoint(counts.length() - 1);
    }

    private static int bucket(long value) {
      if (value < SUBS) {
        return (int) value;
      }

      int exponent = 63 - Long.numberOfLeadingZeros(value);
      int sub = (int) ((value >>> (exponent - SUB_BITS)) & (SUBS - 1));
      return (exponent - SUB_BITS + 1) * SUBS + sub;
    }

    private static long midpoint(int bucket) {
      if (bucket < SUBS) {
        return bucket;
      }

      int exponent = bucket / SUBS + SUB_BITS - 1;
      long sub = bucket % SUBS;
      long low = (1L << exponent) + (sub << (exponent - SUB_BITS));
      long width = 1L << (exponent - SUB_BITS);
      return low + width / 2;
    }
  }
}
