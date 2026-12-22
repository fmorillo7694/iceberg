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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import org.apache.iceberg.aws.s3.S3FileIO;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProcessCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * POC, benchmark only: an {@link S3FileIO} that counts every S3 request and the bytes it moves.
 * Credentials come from the default chain, or from {@code RECORD_INDEX_CRED_COMMAND} (a command
 * printing the credential_process JSON) when set. The region is {@code AWS_REGION}.
 */
public class BenchS3FileIO extends S3FileIO {
  private static final Map<String, LongAdder> REQUESTS = new ConcurrentHashMap<>();
  private static final Map<String, LongAdder> BYTES_IN = new ConcurrentHashMap<>();
  private static final Map<String, LongAdder> BYTES_OUT = new ConcurrentHashMap<>();

  public BenchS3FileIO() {
    super(BenchS3FileIO::newClient);
  }

  public static void reset() {
    REQUESTS.clear();
    BYTES_IN.clear();
    BYTES_OUT.clear();
  }

  /** Requests by S3 operation, such as GetObject and PutObject. */
  public static Map<String, Long> requests() {
    return snapshot(REQUESTS);
  }

  /** Response body bytes by operation, from Content-Length. */
  public static Map<String, Long> bytesReceived() {
    return snapshot(BYTES_IN);
  }

  /** Request body bytes by operation, from Content-Length. */
  public static Map<String, Long> bytesSent() {
    return snapshot(BYTES_OUT);
  }

  private static Map<String, Long> snapshot(Map<String, LongAdder> counters) {
    Map<String, Long> copy = new java.util.TreeMap<>();
    counters.forEach((name, adder) -> copy.put(name, adder.sum()));
    return copy;
  }

  private static S3Client newClient() {
    String command = System.getenv("RECORD_INDEX_CRED_COMMAND");
    AwsCredentialsProvider credentials =
        command != null
            ? ProcessCredentialsProvider.builder().command(command).build()
            : DefaultCredentialsProvider.builder().build();
    return S3Client.builder()
        .region(Region.of(System.getenv().getOrDefault("AWS_REGION", "us-west-2")))
        .credentialsProvider(credentials)
        .overrideConfiguration(
            ClientOverrideConfiguration.builder().addExecutionInterceptor(new Counter()).build())
        .build();
  }

  private static class Counter implements ExecutionInterceptor {
    @Override
    public void afterTransmission(
        Context.AfterTransmission context, ExecutionAttributes executionAttributes) {
      String operation = context.request().getClass().getSimpleName().replace("Request", "");
      REQUESTS.computeIfAbsent(operation, unused -> new LongAdder()).increment();
      long sent =
          context
              .httpRequest()
              .firstMatchingHeader("Content-Length")
              .map(Long::parseLong)
              .orElse(0L);
      long received =
          context
              .httpResponse()
              .firstMatchingHeader("Content-Length")
              .map(Long::parseLong)
              .orElse(0L);
      BYTES_OUT.computeIfAbsent(operation, unused -> new LongAdder()).add(sent);
      BYTES_IN.computeIfAbsent(operation, unused -> new LongAdder()).add(received);
    }
  }
}
