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
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.io.FileIO;

/**
 * POC: reads from the primary store only and mirrors every write to the secondary store, which
 * persists the index for other engines. The primary is a local performance cache of the secondary.
 */
class WriteThroughRecordIndexStore implements RecordIndexStore {
  private final RecordIndexStore primary;
  private final RecordIndexStore secondary;

  WriteThroughRecordIndexStore(RecordIndexStore primary, RecordIndexStore secondary) {
    this.primary = primary;
    this.secondary = secondary;
  }

  @Override
  public long get(SerializedEqualityValues key) throws IOException {
    return primary.get(key);
  }

  @Override
  public void put(SerializedEqualityValues key, long location) throws IOException {
    primary.put(key, location);
    secondary.put(key, location);
  }

  @Override
  public void remove(SerializedEqualityValues key) throws IOException {
    primary.remove(key);
    secondary.remove(key);
  }

  @Override
  public void clear() throws Exception {
    primary.clear();
    secondary.clear();
  }

  @Override
  public void snapshotState(long checkpointId) throws Exception {
    primary.snapshotState(checkpointId);
    secondary.snapshotState(checkpointId);
  }

  @Override
  public void useLocation(String location, FileIO io) {
    primary.useLocation(location, io);
    secondary.useLocation(location, io);
  }

  @Override
  public long persistedBytes() {
    return secondary.persistedBytes();
  }

  @Override
  public void close() throws IOException {
    try {
      primary.close();
    } finally {
      secondary.close();
    }
  }
}
