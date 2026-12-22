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

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.Map;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.Test;

class TestCachedRecordIndexStore {
  private final CountingStore backing = new CountingStore();

  @Test
  void servesRepeatedLookupsFromCache() throws Exception {
    CachedRecordIndexStore store = new CachedRecordIndexStore(backing, 10, 0);
    store.put(key(1), 7);
    assertThat(store.get(key(1))).isEqualTo(7);
    assertThat(store.get(key(2))).isEqualTo(RecordIndexStore.ABSENT);
    assertThat(store.get(key(2))).isEqualTo(RecordIndexStore.ABSENT);
    assertThat(backing.gets).isEqualTo(1);
  }

  @Test
  void evictsLeastRecentlyUsed() throws Exception {
    CachedRecordIndexStore store = new CachedRecordIndexStore(backing, 2, 0);
    store.put(key(1), 1);
    store.put(key(2), 2);
    store.get(key(1));
    store.put(key(3), 3);
    assertThat(store.get(key(1))).isEqualTo(1);
    assertThat(backing.gets).isZero();
    assertThat(store.get(key(2))).isEqualTo(2);
    assertThat(backing.gets).isEqualTo(1);
  }

  @Test
  void expiresEntriesAfterTtl() throws Exception {
    CachedRecordIndexStore store = new CachedRecordIndexStore(backing, 10, 1);
    store.put(key(1), 1);
    Thread.sleep(5);
    assertThat(store.get(key(1))).isEqualTo(1);
    assertThat(backing.gets).isEqualTo(1);
  }

  @Test
  void removeWritesThroughAndCachesAbsence() throws Exception {
    CachedRecordIndexStore store = new CachedRecordIndexStore(backing, 10, 0);
    store.put(key(1), 1);
    store.remove(key(1));
    assertThat(store.get(key(1))).isEqualTo(RecordIndexStore.ABSENT);
    assertThat(backing.locations).doesNotContainKey(key(1));
    assertThat(backing.gets).isZero();
  }

  private static SerializedEqualityValues key(int value) {
    return new SerializedEqualityValues(ByteBuffer.allocate(4).putInt(value).array());
  }

  /** A store in a map that counts lookups. */
  private static class CountingStore implements RecordIndexStore {
    private final Map<SerializedEqualityValues, Long> locations = Maps.newHashMap();
    private int gets = 0;

    @Override
    public long get(SerializedEqualityValues key) {
      gets++;
      return locations.getOrDefault(key, ABSENT);
    }

    @Override
    public void put(SerializedEqualityValues key, long location) {
      locations.put(key, location);
    }

    @Override
    public void remove(SerializedEqualityValues key) {
      locations.remove(key);
    }

    @Override
    public void clear() {
      locations.clear();
    }

    @Override
    public void snapshotState(long checkpointId) {}

    @Override
    public void close() {}
  }
}
