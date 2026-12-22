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

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * POC, benchmark only: keeps the record index files on another file IO than the table's, chosen by
 * the environment, so the index can sit on an object store while the table stays local.
 *
 * <p>{@code RECORD_INDEX_LOCATION} is the base location, {@code RECORD_INDEX_IO_IMPL} the {@link
 * FileIO} class. Without both, the table's location and file IO are used.
 *
 * <p>shortcut: environment variables and one shared IO per JVM, upgrade to a table property if the
 * record index leaves the POC.
 */
final class RecordIndexIoOverride {
  private static final String LOCATION = System.getenv("RECORD_INDEX_LOCATION");
  private static final String IO_IMPL = System.getenv("RECORD_INDEX_IO_IMPL");

  private static FileIO shared;

  private RecordIndexIoOverride() {}

  static boolean enabled() {
    return LOCATION != null && IO_IMPL != null;
  }

  static String location(String tableIndexLocation) {
    if (!enabled()) {
      return tableIndexLocation;
    }

    // one directory per table, derived from where the table would keep the index
    String name = Integer.toHexString(tableIndexLocation.hashCode());
    return LOCATION.replaceAll("/+$", "") + "/" + name;
  }

  static synchronized FileIO io(FileIO tableIo) {
    if (!enabled()) {
      return tableIo;
    }

    if (shared == null) {
      shared = CatalogUtil.loadFileIO(IO_IMPL, ImmutableMap.of(), null);
    }

    return shared;
  }
}
