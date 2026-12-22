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

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * POC variant C: a bounded LRU cache with a time-to-live in front of another store. Writes go
 * through to the store and into the cache; a removed or missing key is cached as absent.
 *
 * <p>The cache needs no invalidation here because each key has one writer subtask, and it starts
 * empty after every restore. shortcut: a cache shared with other writers of the index would have to
 * drop entries older than the snapshot it reads, using the entry's snapshot id; not done.
 */
class CachedRecordIndexStore implements RecordIndexStore {
  private final RecordIndexStore delegate;
  private final long ttlNanos;
  private final Map<SerializedEqualityValues, long[]> cache;

  CachedRecordIndexStore(RecordIndexStore delegate, int maxEntries, long ttlMillis) {
    Preconditions.checkArgument(maxEntries > 0, "Invalid record index cache size: %s", maxEntries);
    this.delegate = delegate;
    this.ttlNanos = ttlMillis > 0 ? ttlMillis * 1_000_000L : Long.MAX_VALUE;
    this.cache =
        new LinkedHashMap<>(16, 0.75f, true) {
          @Override
          protected boolean removeEldestEntry(Map.Entry<SerializedEqualityValues, long[]> eldest) {
            return size() > maxEntries;
          }
        };
  }

  @Override
  public long get(SerializedEqualityValues key) throws IOException {
    long now = System.nanoTime();
    long[] cached = cache.get(key);
    if (cached != null && now - cached[1] < ttlNanos) {
      RecordIndexMetrics.CACHE_HITS.increment();
      return cached[0];
    }

    RecordIndexMetrics.CACHE_MISSES.increment();
    long location = delegate.get(key);
    cache.put(key, new long[] {location, now});
    return location;
  }

  @Override
  public void put(SerializedEqualityValues key, long location) throws IOException {
    delegate.put(key, location);
    cache.put(key, new long[] {location, System.nanoTime()});
  }

  @Override
  public void remove(SerializedEqualityValues key) throws IOException {
    delegate.remove(key);
    cache.put(key, new long[] {ABSENT, System.nanoTime()});
  }

  @Override
  public void clear() throws Exception {
    cache.clear();
    delegate.clear();
  }

  @Override
  public void snapshotState(long checkpointId) throws Exception {
    delegate.snapshotState(checkpointId);
  }

  @Override
  public void useLocation(String location, FileIO io) {
    delegate.useLocation(location, io);
  }

  @Override
  public long persistedBytes() {
    return delegate.persistedBytes();
  }

  @Override
  public void close() throws IOException {
    cache.clear();
    delegate.close();
  }
}
