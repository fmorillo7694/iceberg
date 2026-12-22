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

/**
 * POC: stand-in values for the optional DV pointer of an index entry, so its size can be measured.
 * The writer does not know a row's DV when it indexes the row; a real entry would carry the puffin
 * path and blob offset of the data file's current DV. Every entry gets one here, the worst case.
 */
final class DvPointers {
  private static final long PUFFIN_MAGIC_BYTES = 4;
  private static final long BLOB_STRIDE = 64;
  private static final int FILE_BITS = 20;

  private DvPointers() {}

  static String dvPath(String dataFilePath) {
    return dataFilePath + "-dv.puffin";
  }

  static long blobOffset(int fileId) {
    return PUFFIN_MAGIC_BYTES + (fileId & ((1 << FILE_BITS) - 1)) * BLOB_STRIDE;
  }

  /** (DV file id, blob offset) packed like a location, for the Flink-state store. */
  static long standIn(long location) {
    int fileId = (int) (location >>> 32);
    return ((long) fileId << 32) | blobOffset(fileId);
  }
}
