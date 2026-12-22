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

import java.io.Closeable;
import java.io.IOException;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.io.FileIO;

/**
 * POC: the key to row-location index of an index-dv upsert writer. A location is a packed (file id,
 * row position) as the writer assigns it.
 *
 * <p>Calls for a key are made while that key is the writer's current key, which a store backed by
 * Flink keyed state relies on.
 */
public interface RecordIndexStore extends Closeable {
  long ABSENT = -1L;

  /**
   * Returns the location of the key's live row.
   *
   * @param key the serialized equality key
   * @return the packed location, or {@link #ABSENT}
   */
  long get(SerializedEqualityValues key) throws IOException;

  /**
   * Sets the location of the key's live row.
   *
   * @param key the serialized equality key
   * @param location a packed location, not negative
   */
  void put(SerializedEqualityValues key, long location) throws IOException;

  /**
   * Removes the key.
   *
   * @param key the serialized equality key
   */
  void remove(SerializedEqualityValues key) throws IOException;

  /** Removes every key this subtask owns. */
  void clear() throws Exception;

  /**
   * Persists the changes made since the previous checkpoint so a restore of this checkpoint sees
   * them, and records the store's state in operator state.
   *
   * @param checkpointId the checkpoint being taken
   */
  void snapshotState(long checkpointId) throws Exception;

  /**
   * Sets where a store that writes files puts new ones. Restored files keep their location.
   *
   * @param location a directory
   * @param io the file IO to write and read with
   */
  default void useLocation(String location, FileIO io) {}

  /**
   * Returns the bytes this store keeps persisted outside Flink state for its live entries.
   *
   * @return the byte count, or -1 when the store keeps its entries in Flink state
   */
  default long persistedBytes() {
    return -1;
  }
}
