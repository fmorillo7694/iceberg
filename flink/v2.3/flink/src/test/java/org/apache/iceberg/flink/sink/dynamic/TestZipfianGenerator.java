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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Random;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;

class TestZipfianGenerator {
  private static final int SAMPLES = 200_000;

  @Test
  void samplesStayInRange() {
    ZipfianGenerator zipf = new ZipfianGenerator(1_000, 1.0);
    Random random = new Random(1);
    for (int i = 0; i < SAMPLES; i++) {
      assertThat(zipf.next(random)).isBetween(0L, 999L);
    }
  }

  @Test
  void headRanksFollowHarmonicMass() {
    long n = 100_000_000L;
    ZipfianGenerator zipf = new ZipfianGenerator(n, 1.0);
    Random random = new Random(2);
    int top = 0;
    long head = n / 10;
    for (int i = 0; i < SAMPLES; i++) {
      if (zipf.next(random) < head) {
        top++;
      }
    }

    // mass of the first 10% of ranks is about ln(n/10) / ln(n)
    double expected = Math.log(head) / Math.log(n);
    assertThat(top / (double) SAMPLES).isCloseTo(expected, Offset.offset(0.01));
  }
}
