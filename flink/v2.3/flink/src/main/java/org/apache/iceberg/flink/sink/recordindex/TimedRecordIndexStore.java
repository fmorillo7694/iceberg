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

/** POC: records the latency of every call into {@link RecordIndexMetrics}. */
class TimedRecordIndexStore implements RecordIndexStore {
  private final RecordIndexStore delegate;

  TimedRecordIndexStore(RecordIndexStore delegate) {
    this.delegate = delegate;
  }

  @Override
  public long get(SerializedEqualityValues key) throws IOException {
    long start = System.nanoTime();
    long location = delegate.get(key);
    RecordIndexMetrics.GET_NANOS.record(System.nanoTime() - start);
    RecordIndexMetrics.GETS.increment();
    if (location != ABSENT) {
      RecordIndexMetrics.FOUND.increment();
    }

    return location;
  }

  @Override
  public void put(SerializedEqualityValues key, long location) throws IOException {
    long start = System.nanoTime();
    delegate.put(key, location);
    RecordIndexMetrics.PUT_NANOS.record(System.nanoTime() - start);
  }

  @Override
  public void remove(SerializedEqualityValues key) throws IOException {
    delegate.remove(key);
  }

  @Override
  public void clear() throws Exception {
    delegate.clear();
  }

  @Override
  public void snapshotState(long checkpointId) throws Exception {
    long start = System.nanoTime();
    delegate.snapshotState(checkpointId);
    RecordIndexMetrics.SNAPSHOT_NANOS.record(System.nanoTime() - start);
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
    delegate.close();
  }
}
