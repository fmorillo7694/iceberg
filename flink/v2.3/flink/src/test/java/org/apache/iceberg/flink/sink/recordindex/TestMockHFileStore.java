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
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestMockHFileStore {
  private static final int MAX_PARALLELISM = 128;
  private static final int SHARDS = 4;

  @TempDir private Path dir;
  private final Map<Integer, String> paths = Maps.newHashMap();
  private final Map<String, Integer> ids = Maps.newHashMap();
  private final HadoopFileIO io = new HadoopFileIO(new Configuration());

  @BeforeEach
  void registerFiles() {
    for (int id = 0; id < 4; id++) {
      paths.put(id, "file:/data/file-" + id + ".parquet");
      ids.put("file:/data/file-" + id + ".parquet", id);
    }
  }

  @Test
  void readsBufferedAndPersistedEntries() throws Exception {
    MockHFileStore store = open(new MemoryListState(), 0);
    store.put(key(1), location(1, 10));
    assertThat(store.get(key(1))).isEqualTo(location(1, 10));

    store.snapshotState(1);
    assertThat(store.get(key(1))).isEqualTo(location(1, 10));
    assertThat(store.get(key(2))).isEqualTo(RecordIndexStore.ABSENT);
    assertThat(store.persistedBytes()).isPositive();
  }

  @Test
  void newerFileShadowsOlder() throws Exception {
    MockHFileStore store = open(new MemoryListState(), 0);
    store.put(key(1), location(1, 10));
    store.put(key(2), location(1, 11));
    store.snapshotState(1);
    store.put(key(1), location(2, 0));
    store.remove(key(2));
    store.snapshotState(2);

    assertThat(store.get(key(1))).isEqualTo(location(2, 0));
    assertThat(store.get(key(2))).isEqualTo(RecordIndexStore.ABSENT);
  }

  @Test
  void compactionKeepsNewestEntries() throws Exception {
    MockHFileStore store = open(new MemoryListState(), 0);
    int checkpoints = MockHFileStore.COMPACT_AFTER_FILES + 3;
    for (int checkpoint = 1; checkpoint <= checkpoints; checkpoint++) {
      for (int k = 0; k < 200; k++) {
        store.put(key(k), location(checkpoint % 4, k));
      }

      store.snapshotState(checkpoint);
    }

    for (int k = 0; k < 200; k++) {
      assertThat(store.get(key(k))).isEqualTo(location(checkpoints % 4, k));
    }
  }

  @Test
  void restoreSeesTheCheckpointedIndex() throws Exception {
    MemoryListState state = new MemoryListState();
    MockHFileStore store = open(state, 0);
    store.put(key(1), location(1, 10));
    store.snapshotState(1);
    List<byte[]> checkpoint1 = Lists.newArrayList(state.get());
    store.put(key(1), location(2, 20));
    store.put(key(3), location(2, 21));
    store.snapshotState(2);

    MockHFileStore restored = open(new MemoryListState(checkpoint1), 1);
    assertThat(restored.get(key(1))).isEqualTo(location(1, 10));
    assertThat(restored.get(key(3))).isEqualTo(RecordIndexStore.ABSENT);
    restored.put(key(1), location(3, 30));
    restored.snapshotState(2);
    assertThat(restored.get(key(1))).isEqualTo(location(3, 30));
  }

  @Test
  void clearVoidsRestoredEntries() throws Exception {
    MemoryListState state = new MemoryListState();
    MockHFileStore store = open(state, 0);
    store.put(key(1), location(1, 10));
    store.snapshotState(1);

    MockHFileStore restored = open(new MemoryListState(Lists.newArrayList(state.get())), 1);
    restored.clear();
    assertThat(restored.get(key(1))).isEqualTo(RecordIndexStore.ABSENT);
    restored.put(key(1), location(2, 5));
    restored.snapshotState(2);
    assertThat(restored.get(key(1))).isEqualTo(location(2, 5));
  }

  private MockHFileStore open(MemoryListState state, long restoredCheckpointId) throws Exception {
    MockHFileStore store =
        new MockHFileStore(
            state,
            state.get(),
            restoredCheckpointId,
            SHARDS,
            true,
            0,
            1,
            0,
            MAX_PARALLELISM,
            KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(MAX_PARALLELISM, 1, 0),
            paths::get,
            path -> ids.getOrDefault(path, -1));
    store.useLocation(dir.toUri().toString(), io);
    return store;
  }

  private static SerializedEqualityValues key(int value) {
    return new SerializedEqualityValues(ByteBuffer.allocate(4).putInt(value).array());
  }

  private static long location(int fileId, long pos) {
    return ((long) fileId << 32) | pos;
  }

  /** A list state in memory. */
  private static class MemoryListState implements ListState<byte[]> {
    private List<byte[]> values;

    MemoryListState() {
      this(Lists.newArrayList());
    }

    MemoryListState(List<byte[]> values) {
      this.values = values;
    }

    @Override
    public void update(List<byte[]> newValues) {
      this.values = Lists.newArrayList(newValues);
    }

    @Override
    public void addAll(List<byte[]> newValues) {
      values.addAll(newValues);
    }

    @Override
    public Iterable<byte[]> get() {
      return values;
    }

    @Override
    public void add(byte[] value) {
      values.add(value);
    }

    @Override
    public void clear() {
      values.clear();
    }
  }
}
