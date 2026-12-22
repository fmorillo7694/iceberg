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
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.KeyedStateBackend;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;

/**
 * POC variant A: the index in Flink keyed state, one value per key under the writer's current key.
 * With the DV pointer, the value also holds a stand-in (DV file id, blob offset) so its size can be
 * measured; nothing reads it.
 */
class FlinkKeyedStateStore implements RecordIndexStore {
  private final KeyedStateBackend<SerializedEqualityValues> backend;
  private final ValueStateDescriptor<Long> locationDescriptor;
  private final ValueStateDescriptor<long[]> entryDescriptor;
  private final ValueState<Long> location;
  private final ValueState<long[]> entry;

  FlinkKeyedStateStore(
      KeyedStateStore store,
      KeyedStateBackend<SerializedEqualityValues> backend,
      String stateName,
      boolean dvPointer) {
    this.backend = backend;
    if (dvPointer) {
      this.locationDescriptor = null;
      this.location = null;
      this.entryDescriptor =
          new ValueStateDescriptor<>(
              stateName + "-with-dv", PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO);
      this.entry = store.getState(entryDescriptor);
    } else {
      this.locationDescriptor = new ValueStateDescriptor<>(stateName, Types.LONG);
      this.location = store.getState(locationDescriptor);
      this.entryDescriptor = null;
      this.entry = null;
    }
  }

  @Override
  public long get(SerializedEqualityValues key) throws IOException {
    if (location != null) {
      Long packed = location.value();
      return packed != null ? packed : ABSENT;
    }

    long[] value = entry.value();
    return value != null ? value[0] : ABSENT;
  }

  @Override
  public void put(SerializedEqualityValues key, long packed) throws IOException {
    if (location != null) {
      location.update(packed);
    } else {
      entry.update(new long[] {packed, DvPointers.standIn(packed)});
    }
  }

  @Override
  public void remove(SerializedEqualityValues key) {
    if (location != null) {
      location.clear();
    } else {
      entry.clear();
    }
  }

  @Override
  public void clear() throws Exception {
    if (location != null) {
      backend.applyToAllKeys(
          VoidNamespace.INSTANCE,
          VoidNamespaceSerializer.INSTANCE,
          locationDescriptor,
          (key, state) -> state.clear());
    } else {
      backend.applyToAllKeys(
          VoidNamespace.INSTANCE,
          VoidNamespaceSerializer.INSTANCE,
          entryDescriptor,
          (key, state) -> state.clear());
    }
  }

  @Override
  public void snapshotState(long checkpointId) {}

  @Override
  public void close() {}
}
