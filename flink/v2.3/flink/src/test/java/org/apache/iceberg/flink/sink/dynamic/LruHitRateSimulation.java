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
package org.apache.iceberg.flink.sink.dynamic;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * POC, benchmark only: the converged hit rate of an LRU cache of {@code SIM_CACHE} entries over
 * {@code SIM_KEYS} keys under the Zipfian stream, found by replaying the stream with no store
 * behind it. Runs only when {@code SIM_KEYS} is set; appends one line per cache size to sim.txt.
 */
class LruHitRateSimulation {
  @Test
  void converge() {
    String keysEnv = System.getenv("SIM_KEYS");
    assumeTrue(keysEnv != null);
    long keys = Long.parseLong(keysEnv);
    double alpha = Double.parseDouble(System.getenv().getOrDefault("SIM_ALPHA", "1.0"));
    for (String size : System.getenv().getOrDefault("SIM_CACHES", "100000").split(",")) {
      int cache = Integer.parseInt(size);
      Map<Long, Boolean> lru =
          new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Long, Boolean> eldest) {
              return size() > cache;
            }
          };
      ZipfianGenerator zipf = new ZipfianGenerator(keys, alpha);
      Random random = new Random(7);
      long warm = 10L * cache;
      for (long i = 0; i < warm; i++) {
        lru.put(zipf.next(random), Boolean.TRUE);
      }

      long samples = 5_000_000L;
      long hits = 0;
      for (long i = 0; i < samples; i++) {
        long key = zipf.next(random);
        if (lru.get(key) != null) {
          hits++;
        } else {
          lru.put(key, Boolean.TRUE);
        }
      }

      String line =
          String.format(
              "SIM keys=%d alpha=%s cache=%d lruHitRate=%.4f%n",
              keys, alpha, cache, hits / (double) samples);
      try {
        Path out = Path.of("build", "reports", "record-index-benchmark", "sim.txt");
        Files.createDirectories(out.getParent());
        Files.writeString(out, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
