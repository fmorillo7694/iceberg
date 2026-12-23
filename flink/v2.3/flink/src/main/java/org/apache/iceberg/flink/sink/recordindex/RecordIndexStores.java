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

import java.io.Serializable;
import java.util.Locale;
import java.util.function.IntFunction;
import java.util.function.ToIntFunction;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;

/** POC: creates the record index store an index-dv writer is configured with. */
public final class RecordIndexStores {
  private RecordIndexStores() {}

  /** Where the index lives, chosen by {@code upsert-mode}. */
  public enum Kind {
    FLINK_STATE("index-dv"),
    ICEBERG_RECORD_INDEX("iceberg-record-index"),
    ICEBERG_RECORD_INDEX_CACHED("iceberg-record-index-cached"),
    FLINK_STATE_WRITE_THROUGH("index-dv-write-through");

    private final String mode;

    Kind(String mode) {
      this.mode = mode;
    }

    public String mode() {
      return mode;
    }

    /**
     * Returns the kind for an {@code upsert-mode} value.
     *
     * @param mode the upsert mode
     * @return the kind, or null when the mode does not use a record index
     */
    public static Kind fromMode(String mode) {
      String normalized = mode.toLowerCase(Locale.ROOT);
      for (Kind kind : values()) {
        if (kind.mode.equals(normalized)) {
          return kind;
        }
      }

      return null;
    }
  }

  /** The store settings of a writer. */
  public static final class Config implements Serializable {
    private final Kind kind;
    private final boolean dvPointer;
    private final int shards;
    private final int cacheSize;
    private final long cacheTtlMillis;

    public Config(Kind kind, boolean dvPointer, int shards, int cacheSize, long cacheTtlMillis) {
      this.kind = kind;
      this.dvPointer = dvPointer;
      this.shards = shards;
      this.cacheSize = cacheSize;
      this.cacheTtlMillis = cacheTtlMillis;
    }

    public Kind kind() {
      return kind;
    }

    public boolean dvPointer() {
      return dvPointer;
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(this)
          .add("kind", kind)
          .add("dvPointer", dvPointer)
          .add("shards", shards)
          .add("cacheSize", cacheSize)
          .add("cacheTtlMillis", cacheTtlMillis)
          .toString();
    }
  }

  /**
   * Creates the store of a writer subtask, restoring its state.
   *
   * @param config the store settings
   * @param context the writer's state initialization context
   * @param backend the writer's keyed state backend
   * @param stateName the name of the writer's index state
   * @param taskInfo the writer subtask
   * @param pathOf resolves a writer file id to its path
   * @param idOf resolves a path to the writer's file id, or -1
   * @return the store, which the caller closes
   */
  public static RecordIndexStore create(
      Config config,
      StateInitializationContext context,
      KeyedStateBackend<SerializedEqualityValues> backend,
      String stateName,
      TaskInfo taskInfo,
      IntFunction<String> pathOf,
      ToIntFunction<String> idOf)
      throws Exception {
    RecordIndexStore store =
        switch (config.kind) {
          case FLINK_STATE ->
              new FlinkKeyedStateStore(
                  context.getKeyedStateStore(), backend, stateName, config.dvPointer);
          case ICEBERG_RECORD_INDEX ->
              fileStore(config, context, stateName, taskInfo, pathOf, idOf);
          case ICEBERG_RECORD_INDEX_CACHED ->
              new CachedRecordIndexStore(
                  fileStore(config, context, stateName, taskInfo, pathOf, idOf),
                  config.cacheSize,
                  config.cacheTtlMillis);
          case FLINK_STATE_WRITE_THROUGH ->
              new WriteThroughRecordIndexStore(
                  new FlinkKeyedStateStore(
                      context.getKeyedStateStore(), backend, stateName, config.dvPointer),
                  fileStore(config, context, stateName, taskInfo, pathOf, idOf));
        };
    return new TimedRecordIndexStore(store);
  }

  private static MockHFileStore fileStore(
      Config config,
      StateInitializationContext context,
      String stateName,
      TaskInfo taskInfo,
      IntFunction<String> pathOf,
      ToIntFunction<String> idOf)
      throws Exception {
    ListState<byte[]> state =
        context
            .getOperatorStateStore()
            .getUnionListState(
                new ListStateDescriptor<>(
                    stateName + "-record-index-files",
                    PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO));
    int maxParallelism = taskInfo.getMaxNumberOfParallelSubtasks();
    int parallelism = taskInfo.getNumberOfParallelSubtasks();
    int subtask = taskInfo.getIndexOfThisSubtask();
    return new MockHFileStore(
        state,
        state.get(),
        context.getRestoredCheckpointId().orElse(0L),
        config.shards,
        config.dvPointer,
        subtask,
        parallelism,
        taskInfo.getAttemptNumber(),
        maxParallelism,
        KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(
            maxParallelism, parallelism, subtask),
        pathOf,
        idOf);
  }
}
