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

import static org.apache.iceberg.flink.TestFixtures.DATABASE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.stream.Stream;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.checkpoint.AbstractCheckpointStats;
import org.apache.flink.runtime.checkpoint.CheckpointStatsStatus;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import org.apache.flink.streaming.util.TestStreamEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderHelper;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.FlinkWriteOptions;
import org.apache.iceberg.flink.HadoopCatalogExtension;
import org.apache.iceberg.flink.MiniFlinkClusterExtension;
import org.apache.iceberg.flink.TestFixtures;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.flink.maintenance.operator.StructLikeSerializer;
import org.apache.iceberg.flink.sink.recordindex.BenchS3FileIO;
import org.apache.iceberg.flink.sink.recordindex.RecordIndexMetrics;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.hash.Hashing;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * POC: rough numbers for the dynamic sink's index-dv mode on RocksDB. Runs only when its
 * environment variables are set; laptop numbers.
 */
@Timeout(value = 10800)
class DynamicIndexDvBenchmark {
  @RegisterExtension
  static final HadoopCatalogExtension CATALOG_EXTENSION =
      new HadoopCatalogExtension(DATABASE, TestFixtures.TABLE);

  private static final int PARALLELISM = 2;
  private static final int MAX_PARALLELISM = 128;
  private static final int LOAD_CHUNK = 250_000;
  private static final int WARM_KEYS_PER_TABLE = 64;
  private static final TypeInformation<Row> INPUT_TYPE =
      Types.ROW(Types.STRING, Types.INT, Types.STRING, Types.INT);

  @TempDir private Path checkpointDir;
  @TempDir private Path savepointDir;
  @TempDir private Path loadDir;
  private MiniCluster cluster;

  @BeforeEach
  void startCluster() throws Exception {
    Configuration config =
        new Configuration(MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG);
    config.set(TaskManagerOptions.MANAGED_MEMORY_SIZE, MemorySize.parse("1024m"));
    config.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
    config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
    config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir.toUri().toString());
    config.set(WebOptions.CHECKPOINTS_HISTORY_SIZE, 1000);
    this.cluster =
        new MiniCluster(
            new MiniClusterConfiguration.Builder()
                .setConfiguration(config)
                .setNumTaskManagers(1)
                .setNumSlotsPerTaskManager(PARALLELISM * 2)
                .build());
    cluster.start();
    TestStreamEnvironment.setAsContext(cluster, PARALLELISM);
  }

  @AfterEach
  void stopCluster() throws Exception {
    TestStreamEnvironment.unsetAsContext();
    cluster.close();
  }

  /**
   * {@code DYN_BENCH_KEYS} keys in each of {@code DYN_BENCH_TABLES} tables (default 3), then random
   * and clustered upserts of a tenth of all keys each, through the dynamic sink.
   */
  @Test
  void dynamicTables() throws Exception {
    String keysEnv = System.getenv("DYN_BENCH_KEYS");
    assumeThat(keysEnv).isNotNull();
    int keys = Integer.parseInt(keysEnv);
    int tables = Integer.parseInt(System.getenv().getOrDefault("DYN_BENCH_TABLES", "3"));
    int updates = keys * tables / 10;
    List<String> names = Lists.newArrayList();
    long loadStart = System.nanoTime();
    for (int i = 0; i < tables; i++) {
      String name = "bench_" + i;
      names.add(name);
      load(name, keys);
    }

    long loadMillis = (System.nanoTime() - loadStart) / 1_000_000;
    PhasedUpserts.reset();
    DynamicIndexDvDataWriter.BOOTSTRAPPED_KEYS.set(0);
    DynamicIndexDvDataWriter.TABLE_BOOTSTRAPS.set(0);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(PARALLELISM);
    env.setMaxParallelism(MAX_PARALLELISM);
    env.enableCheckpointing(1000L);
    DynamicIcebergSink.forInput(
            env.addSource(new PhasedUpserts(names, keys, updates), INPUT_TYPE)
                .uid("source")
                .setParallelism(1))
        .generator(new TestDynamicIcebergSinkIndexDv.Generator(""))
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .immediateTableUpdate(true)
        .writeParallelism(PARALLELISM)
        .uidPrefix("bench")
        .set(FlinkWriteOptions.UPSERT_MODE.key(), "index-dv")
        .append();
    JobClient job = env.executeAsync("dynamic index-dv benchmark");
    while (!PhasedUpserts.EMITTED_ALL.get()) {
      if (job.getJobStatus().get().isTerminalState()) {
        job.getJobExecutionResult().get();
        throw new IllegalStateException("Job ended early");
      }

      Thread.sleep(50);
    }

    Path nativeDir = savepointDir.resolve("native");
    long savepointStart = System.nanoTime();
    String nativeSavepoint =
        job.triggerSavepoint(nativeDir.toString(), SavepointFormatType.NATIVE)
            .get(600, TimeUnit.SECONDS);
    long savepointMillis = (System.nanoTime() - savepointStart) / 1_000_000;
    long nativeBytes = directoryBytes(Path.of(nativeSavepoint.replace("file:", "")));
    job.cancel().get(60, TimeUnit.SECONDS);

    boolean rowsOk = true;
    for (String name : names) {
      rowsOk &= countRows(name) == keys;
    }

    System.out.printf(
        "DYNBENCH tables=%d keysPerTable=%d updatesPerPhase=%d loadMs=%d warmMs=%d"
            + " tableBootstraps=%d bootstrappedKeys=%d randomMs=%d randomPerS=%d clusteredMs=%d"
            + " clusteredPerS=%d nativeSavepointMs=%d nativeSavepointBytes=%d bytesPerKey=%.1f"
            + " rowsOk=%s%n",
        tables,
        keys,
        updates,
        loadMillis,
        PhasedUpserts.PHASE_MILLIS.get(0),
        DynamicIndexDvDataWriter.TABLE_BOOTSTRAPS.get(),
        DynamicIndexDvDataWriter.BOOTSTRAPPED_KEYS.get(),
        PhasedUpserts.PHASE_MILLIS.get(1),
        updates * 1000L / Math.max(1, PhasedUpserts.PHASE_MILLIS.get(1)),
        PhasedUpserts.PHASE_MILLIS.get(2),
        updates * 1000L / Math.max(1, PhasedUpserts.PHASE_MILLIS.get(2)),
        savepointMillis,
        nativeBytes,
        nativeBytes / (double) ((long) keys * tables),
        rowsOk);
    assertThat(rowsOk).isTrue();
  }

  /**
   * State bytes per key in RocksDB for different key encodings: {@code KEY_BENCH_KEYS} keys in a
   * keyed {@code ValueState<Long>}, measured as the size of a native savepoint.
   */
  @Test
  void keyEncodingStateSize() throws Exception {
    String keysEnv = System.getenv("KEY_BENCH_KEYS");
    assumeThat(keysEnv).isNotNull();
    int keys = Integer.parseInt(keysEnv);
    for (String encoding :
        ImmutableList.of("int", "int-table-id", "int-no-table", "long", "uuid", "uuid-hash64")) {
      KeySource.EMITTED_ALL.set(false);
      StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
      env.setParallelism(PARALLELISM);
      env.setMaxParallelism(MAX_PARALLELISM);
      env.enableCheckpointing(1000L);
      env.addSource(
              new KeySource(encoding, keys), TypeInformation.of(SerializedEqualityValues.class))
          .setParallelism(1)
          .keyBy(key -> key, TypeInformation.of(SerializedEqualityValues.class))
          .process(new StoreLocation())
          .setParallelism(PARALLELISM);
      JobClient job = env.executeAsync("key encoding " + encoding);
      while (!KeySource.EMITTED_ALL.get()) {
        Thread.sleep(50);
      }

      Thread.sleep(2000);
      Path dir = savepointDir.resolve("keys-" + encoding);
      String savepoint =
          job.triggerSavepoint(dir.toString(), SavepointFormatType.NATIVE)
              .get(600, TimeUnit.SECONDS);
      long bytes = directoryBytes(Path.of(savepoint.replace("file:", "")));
      job.cancel().get(60, TimeUnit.SECONDS);
      System.out.printf(
          "KEYBENCH encoding=%s keys=%d rawKeyBytes=%d nativeSavepointBytes=%d bytesPerKey=%.1f%n",
          encoding,
          keys,
          KeySource.encode(encoding, 1).data().length,
          bytes,
          bytes / (double) keys);
    }
  }

  /**
   * One cell of the record index benchmark: {@code RIB_KEYS} keys in one table, then random and
   * clustered upserts of a tenth of the keys each, with the store chosen by {@code RIB_MODE}
   * ({@code upsert-mode}). With {@code RIB_HOT_FRACTION} the random phase picks one of the first
   * {@code RIB_HOT_KEYS} keys with that probability, after touching them all once in the warm
   * phase. Writes {@code build/reports/record-index-benchmark/<RIB_LABEL>.json}.
   */
  @Test
  @SuppressWarnings("checkstyle:CyclomaticComplexity")
  void recordIndex() throws Exception {
    String keysEnv = System.getenv("RIB_KEYS");
    assumeThat(keysEnv).isNotNull();
    int keys = Integer.parseInt(keysEnv);
    String mode = System.getenv().getOrDefault("RIB_MODE", "index-dv");
    boolean dvPointer = Boolean.parseBoolean(System.getenv().getOrDefault("RIB_DV", "false"));
    String shards = System.getenv().getOrDefault("RIB_SHARDS", "10");
    String cacheSize = System.getenv().getOrDefault("RIB_CACHE_SIZE", "500000");
    double hotFraction = Double.parseDouble(System.getenv().getOrDefault("RIB_HOT_FRACTION", "0"));
    int hotKeys = Integer.parseInt(System.getenv().getOrDefault("RIB_HOT_KEYS", "100000"));
    String label =
        System.getenv()
            .getOrDefault("RIB_LABEL", mode + "-" + keys + (dvPointer ? "-dv" : "-nodv"));
    String distribution = System.getenv().getOrDefault("RIB_DIST", "uniform");
    double zipfAlpha = Double.parseDouble(System.getenv().getOrDefault("RIB_ZIPF_ALPHA", "1.0"));
    int phases = Integer.parseInt(System.getenv().getOrDefault("RIB_PHASES", "2"));
    long warmOps = Long.parseLong(System.getenv().getOrDefault("RIB_WARM_OPS", "0"));
    long cacheTtlMs = Long.parseLong(System.getenv().getOrDefault("RIB_CACHE_TTL_MS", "600000"));
    long checkpointTimeoutMin =
        Long.parseLong(System.getenv().getOrDefault("RIB_CKPT_TIMEOUT_MIN", "25"));
    // RIB_UPDATES caps the upserts per phase, for stores whose lookups cost milliseconds each
    int updates =
        Math.min(
            keys / 10,
            Integer.parseInt(System.getenv().getOrDefault("RIB_UPDATES", "-1")) < 0
                ? Integer.MAX_VALUE
                : Integer.parseInt(System.getenv("RIB_UPDATES")));

    long loadStart = System.nanoTime();
    load("bench_0", keys);
    long loadMillis = (System.nanoTime() - loadStart) / 1_000_000;
    ZipfianGenerator zipf =
        "zipf".equals(distribution) ? new ZipfianGenerator(keys, zipfAlpha) : null;
    RecordIndexUpserts.reset();
    RecordIndexMetrics.reset();
    RecordIndexMetrics.resetStores();
    BenchS3FileIO.reset();
    DynamicIndexDvDataWriter.BOOTSTRAPPED_KEYS.set(0);
    DynamicIndexDvDataWriter.BOOTSTRAP_MILLIS.set(0);
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(PARALLELISM);
    env.setMaxParallelism(MAX_PARALLELISM);
    env.enableCheckpointing(1000L);
    // a slow bootstrap holds the first barrier; measure it instead of failing, and never restart
    env.getCheckpointConfig().setCheckpointTimeout(TimeUnit.MINUTES.toMillis(checkpointTimeoutMin));
    env.configure(
        new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none"),
        DynamicIndexDvBenchmark.class.getClassLoader());
    DynamicIcebergSink.forInput(
            env.addSource(
                    new RecordIndexUpserts(
                        "bench_0", keys, updates, hotFraction, hotKeys, phases, zipf, warmOps),
                    INPUT_TYPE)
                .uid("source")
                .setParallelism(1))
        .generator(new TestDynamicIcebergSinkIndexDv.Generator(""))
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .immediateTableUpdate(true)
        .writeParallelism(PARALLELISM)
        .uidPrefix("bench")
        .set(FlinkWriteOptions.UPSERT_MODE.key(), mode)
        .set(FlinkWriteOptions.UPSERT_RECORD_INDEX_DV_POINTER.key(), String.valueOf(dvPointer))
        .set(FlinkWriteOptions.UPSERT_RECORD_INDEX_SHARDS.key(), shards)
        .set(FlinkWriteOptions.UPSERT_RECORD_INDEX_CACHE_SIZE.key(), cacheSize)
        .set(FlinkWriteOptions.UPSERT_RECORD_INDEX_CACHE_TTL_MS.key(), String.valueOf(cacheTtlMs))
        .append();
    JobClient job = env.executeAsync("record index benchmark " + label);
    while (!RecordIndexUpserts.EMITTED_ALL.get()) {
      if (job.getJobStatus().get().isTerminalState()) {
        job.getJobExecutionResult().get();
        throw new IllegalStateException("Job ended early");
      }

      Thread.sleep(50);
    }

    System.gc();
    Thread.sleep(500);
    long heapUsed = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    long persistedBytes = RecordIndexMetrics.persistedBytes();
    long persistedEntries = RecordIndexMetrics.persistedEntries();
    Path nativeDir = savepointDir.resolve("native");
    long savepointStart = System.nanoTime();
    String nativeSavepoint =
        job.triggerSavepoint(nativeDir.toString(), SavepointFormatType.NATIVE)
            .get(600, TimeUnit.SECONDS);
    long savepointMillis = (System.nanoTime() - savepointStart) / 1_000_000;
    long nativeBytes = directoryBytes(Path.of(nativeSavepoint.replace("file:", "")));
    List<Long> checkpointMillis = Lists.newArrayList();
    long maxCheckpointBytes = 0;
    for (AbstractCheckpointStats stats :
        cluster
            .getExecutionGraph(job.getJobID())
            .get()
            .getCheckpointStatsSnapshot()
            .getHistory()
            .getCheckpoints()) {
      if (stats.getStatus() == CheckpointStatsStatus.COMPLETED
          && !stats.getProperties().isSavepoint()
          && stats.getCheckpointId() > RecordIndexUpserts.FIRST_UPDATE_CHECKPOINT.get()) {
        checkpointMillis.add(stats.getEndToEndDuration());
        maxCheckpointBytes = Math.max(maxCheckpointBytes, stats.getCheckpointedSize());
      }
    }

    job.cancel().get(60, TimeUnit.SECONDS);
    long rows = countRows("bench_0");

    Map<String, Object> result = Maps.newLinkedHashMap();
    result.put("label", label);
    result.put("mode", mode);
    result.put("dvPointer", dvPointer);
    result.put("keys", keys);
    result.put("updatesPerPhase", updates);
    result.put("shards", Integer.parseInt(shards));
    result.put("cacheSize", Integer.parseInt(cacheSize));
    result.put("hotFraction", hotFraction);
    result.put("hotKeys", hotFraction > 0 ? hotKeys : 0);
    result.put("loadMs", loadMillis);
    result.put("bootstrapMsMaxSubtask", DynamicIndexDvDataWriter.BOOTSTRAP_MILLIS.get());
    result.put("bootstrappedKeys", DynamicIndexDvDataWriter.BOOTSTRAPPED_KEYS.get());
    result.put("distribution", distribution);
    result.put("zipfAlpha", zipf != null ? zipfAlpha : 0);
    result.put("cacheTtlMs", cacheTtlMs);
    result.put("warmOps", warmOps);
    for (int phase = 0; phase < phases; phase++) {
      String name = phase == 0 ? "random" : "clustered";
      long drain = RecordIndexUpserts.DRAIN_MILLIS.get(phase);
      result.put(name + "DrainMs", drain);
      result.put(name + "PerS", updates * 1000L / Math.max(1, drain));
      result.put(name + "PhaseMs", RecordIndexUpserts.PHASE_MILLIS.get(phase));
      result.put(name, RecordIndexUpserts.PHASE_METRICS.get(phase));
    }

    result.put("s3Bucket", System.getenv("RECORD_INDEX_LOCATION"));
    result.put("s3BootstrapAndWarm", RecordIndexUpserts.BOOTSTRAP_S3);
    result.put("checkpointsDuringUpdates", checkpointMillis.size());
    result.put("checkpointMsP50", percentile(checkpointMillis, 0.5));
    result.put("checkpointMsP99", percentile(checkpointMillis, 0.99));
    result.put("checkpointMsMax", percentile(checkpointMillis, 1.0));
    result.put("checkpointMaxIncrementalBytes", maxCheckpointBytes);
    result.put("nativeSavepointMs", savepointMillis);
    result.put("nativeSavepointBytes", nativeBytes);
    result.put("recordIndexFileBytes", persistedBytes);
    result.put("recordIndexFileEntries", persistedEntries);
    long indexBytes = persistedBytes > 0 ? persistedBytes + nativeBytes : nativeBytes;
    result.put("indexBytesPerKey", indexBytes / (double) keys);
    result.put(
        "recordIndexFileBytesPerKey", persistedBytes > 0 ? persistedBytes / (double) keys : 0);
    result.put("savepointBytesPerKey", nativeBytes / (double) keys);
    result.put("heapUsedAfterGcBytes", heapUsed);
    result.put("rows", rows);
    result.put("rowsOk", rows == keys);
    Path out = Path.of("build", "reports", "record-index-benchmark");
    Files.createDirectories(out.resolve(label).getParent());
    Files.writeString(
        out.resolve(label + ".json"),
        JsonUtil.mapper().writerWithDefaultPrettyPrinter().writeValueAsString(result));
    System.out.println("RIB " + JsonUtil.mapper().writeValueAsString(result));
    assertThat(rows).isEqualTo(keys);
  }

  private static long percentile(List<Long> values, double quantile) {
    if (values.isEmpty()) {
      return -1;
    }

    List<Long> sorted = Lists.newArrayList(values);
    sorted.sort(Long::compare);
    int index = (int) Math.ceil(quantile * sorted.size()) - 1;
    return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
  }

  private void load(String name, int keys) throws IOException {
    Table table =
        CATALOG_EXTENSION
            .catalog()
            .createTable(
                TableIdentifier.of(DATABASE, name),
                TestDynamicIcebergSinkIndexDv.SCHEMA_V1,
                PartitionSpec.unpartitioned(),
                ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"));
    GenericAppenderHelper appender = new GenericAppenderHelper(table, FileFormat.PARQUET, loadDir);
    for (int start = 0; start < keys; start += LOAD_CHUNK) {
      List<Record> records = Lists.newArrayList();
      for (int id = start; id < Math.min(keys, start + LOAD_CHUNK); id++) {
        Record record = GenericRecord.create(table.schema());
        record.setField("id", id);
        record.setField("data", "initial-" + id);
        records.add(record);
      }

      appender.appendToTable(records);
    }
  }

  private static long countRows(String name) throws IOException {
    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, name));
    long rows = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).select("id").build()) {
      for (Record ignored : records) {
        rows++;
      }
    }

    return rows;
  }

  private static long directoryBytes(Path dir) throws IOException {
    try (Stream<Path> paths = Files.walk(dir)) {
      return paths.filter(Files::isRegularFile).mapToLong(p -> p.toFile().length()).sum();
    }
  }

  /**
   * Waits for a checkpoint, warms every table on every subtask, then emits a random and a clustered
   * phase of upserts, each in two batches separated by two completed checkpoints.
   */
  private static class PhasedUpserts implements SourceFunction<Row>, CheckpointListener {
    private static final AtomicBoolean EMITTED_ALL = new AtomicBoolean();
    private static final AtomicLongArray PHASE_MILLIS = new AtomicLongArray(3);

    private final List<String> tables;
    private final int keys;
    private final int updates;
    private final AtomicInteger completedCheckpoints = new AtomicInteger();
    private volatile boolean running = true;

    PhasedUpserts(List<String> tables, int keys, int updates) {
      this.tables = tables;
      this.keys = keys;
      this.updates = updates;
    }

    static void reset() {
      EMITTED_ALL.set(false);
      for (int i = 0; i < 3; i++) {
        PHASE_MILLIS.set(i, -1);
      }
    }

    @Override
    public void run(SourceContext<Row> ctx) throws Exception {
      awaitCheckpoints(1);
      long start = System.nanoTime();
      synchronized (ctx.getCheckpointLock()) {
        for (String table : tables) {
          for (int id = 0; id < WARM_KEYS_PER_TABLE; id++) {
            ctx.collect(Row.ofKind(RowKind.UPDATE_AFTER, table, id, "warm-" + id, 1));
          }
        }
      }

      awaitCheckpoints(2);
      PHASE_MILLIS.set(0, (System.nanoTime() - start) / 1_000_000);

      Random random = new Random(keys);
      for (int phase = 1; phase <= 2 && running; phase++) {
        start = System.nanoTime();
        int perBatch = updates / 2;
        for (int batch = 0; batch < 2 && running; batch++) {
          synchronized (ctx.getCheckpointLock()) {
            for (int i = 0; i < perBatch; i++) {
              int seq = batch * perBatch + i;
              String table =
                  tables.get(phase == 1 ? random.nextInt(tables.size()) : seq % tables.size());
              int id =
                  phase == 1
                      ? random.nextInt(keys)
                      : keys / 2 - updates / (2 * tables.size()) + seq / tables.size();
              ctx.collect(Row.ofKind(RowKind.UPDATE_AFTER, table, id, "p" + phase + "-" + seq, 1));
            }
          }

          awaitCheckpoints(2);
        }

        PHASE_MILLIS.set(phase, (System.nanoTime() - start) / 1_000_000);
      }

      EMITTED_ALL.set(true);
      while (running) {
        Thread.sleep(10);
      }
    }

    private void awaitCheckpoints(int count) throws InterruptedException {
      int target = completedCheckpoints.get() + count;
      while (running && completedCheckpoints.get() < target) {
        Thread.sleep(5);
      }
    }

    @Override
    public void cancel() {
      this.running = false;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      completedCheckpoints.incrementAndGet();
    }
  }

  /**
   * Waits for a checkpoint, warms both subtasks (and the hot keys), then emits a random and a
   * clustered phase of upserts, each in two batches. After each batch it waits until the writers
   * have looked up every key of the batch, which times processing without the checkpoint waits,
   * then for two completed checkpoints.
   */
  private static class RecordIndexUpserts implements SourceFunction<Row>, CheckpointListener {
    private static final AtomicBoolean EMITTED_ALL = new AtomicBoolean();
    private static final AtomicLongArray PHASE_MILLIS = new AtomicLongArray(2);
    private static final AtomicLongArray DRAIN_MILLIS = new AtomicLongArray(2);
    private static final AtomicLong FIRST_UPDATE_CHECKPOINT = new AtomicLong();
    private static final List<Map<String, Object>> PHASE_METRICS =
        Collections.synchronizedList(Lists.newArrayList());

    private final String table;
    private final int keys;
    private final int updates;
    private final double hotFraction;
    private final int hotKeys;
    private final int phases;
    private final long warmOps;
    private final ZipfianGenerator zipf;
    private final AtomicInteger completedCheckpoints = new AtomicInteger();
    private final AtomicLong lastCheckpoint = new AtomicLong();
    private volatile boolean running = true;

    RecordIndexUpserts(
        String table,
        int keys,
        int updates,
        double hotFraction,
        int hotKeys,
        int phases,
        ZipfianGenerator zipf,
        long warmOps) {
      this.warmOps = warmOps;
      this.phases = phases;
      this.zipf = zipf;
      this.table = table;
      this.keys = keys;
      this.updates = updates;
      this.hotFraction = hotFraction;
      this.hotKeys = hotKeys;
    }

    static final double[] CDF_QUANTILES = {
      0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 0.995, 0.999, 0.9999
    };
    static final Map<String, Object> BOOTSTRAP_S3 = Maps.newConcurrentMap();

    static void reset() {
      BOOTSTRAP_S3.clear();
      EMITTED_ALL.set(false);
      FIRST_UPDATE_CHECKPOINT.set(Long.MAX_VALUE);
      PHASE_METRICS.clear();
      for (int i = 0; i < 2; i++) {
        PHASE_MILLIS.set(i, -1);
        DRAIN_MILLIS.set(i, -1);
      }
    }

    @Override
    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    public void run(SourceContext<Row> ctx) throws Exception {
      awaitCheckpoints(1);
      synchronized (ctx.getCheckpointLock()) {
        for (int id = 0; id < WARM_KEYS_PER_TABLE; id++) {
          ctx.collect(Row.ofKind(RowKind.UPDATE_AFTER, table, id, "warm-" + id, 1));
        }

        if (hotFraction > 0) {
          for (int id = 0; id < hotKeys; id++) {
            ctx.collect(Row.ofKind(RowKind.UPDATE_AFTER, table, id, "hot-" + id, 1));
          }
        }
      }

      awaitCheckpoints(2);
      Random random = new Random(keys);
      RecordIndexMetrics.reset();
      long warmed = 0;
      while (warmed < warmOps && running) {
        int batch = (int) Math.min(25_000, warmOps - warmed);
        synchronized (ctx.getCheckpointLock()) {
          for (int i = 0; i < batch; i++) {
            int id = zipf != null ? (int) zipf.next(random) : random.nextInt(keys);
            ctx.collect(Row.ofKind(RowKind.UPDATE_AFTER, table, id, "w-" + (warmed + i), 1));
          }
        }

        warmed += batch;
        while (running && RecordIndexMetrics.GETS.sum() < warmed) {
          Thread.sleep(1);
        }

        awaitCheckpoints(2);
      }

      FIRST_UPDATE_CHECKPOINT.set(lastCheckpoint.get());
      for (int phase = 0; phase < phases && running; phase++) {
        if (phase == 0) {
          BOOTSTRAP_S3.putAll(s3Metrics());
        }

        BenchS3FileIO.reset();
        RecordIndexMetrics.reset();
        long start = System.nanoTime();
        long drainNanos = 0;
        int perBatch = updates / 2;
        for (int batch = 0; batch < 2 && running; batch++) {
          long batchStart = System.nanoTime();
          synchronized (ctx.getCheckpointLock()) {
            for (int i = 0; i < perBatch; i++) {
              int seq = batch * perBatch + i;
              int id;
              if (phase == 1) {
                id = keys / 2 - updates / 2 + seq;
              } else if (zipf != null) {
                id = (int) zipf.next(random);
              } else if (hotFraction > 0 && random.nextDouble() < hotFraction) {
                id = random.nextInt(hotKeys);
              } else {
                id = random.nextInt(keys);
              }

              ctx.collect(Row.ofKind(RowKind.UPDATE_AFTER, table, id, "p" + phase + "-" + seq, 1));
            }
          }

          long target = (long) (batch + 1) * perBatch;
          while (running && RecordIndexMetrics.GETS.sum() < target) {
            Thread.sleep(1);
          }

          drainNanos += System.nanoTime() - batchStart;
          awaitCheckpoints(2);
        }

        DRAIN_MILLIS.set(phase, drainNanos / 1_000_000);
        PHASE_MILLIS.set(phase, (System.nanoTime() - start) / 1_000_000);
        PHASE_METRICS.add(phaseMetrics());
      }

      EMITTED_ALL.set(true);
      while (running) {
        Thread.sleep(10);
      }
    }

    private static Map<String, Object> s3Metrics() {
      Map<String, Object> metrics = Maps.newLinkedHashMap();
      metrics.put("s3Requests", BenchS3FileIO.requests());
      metrics.put("s3BytesReceived", BenchS3FileIO.bytesReceived());
      metrics.put("s3BytesSent", BenchS3FileIO.bytesSent());
      return metrics;
    }

    private static Map<String, Object> phaseMetrics() {
      Map<String, Object> metrics = Maps.newLinkedHashMap();
      metrics.put("getNsP50", RecordIndexMetrics.GET_NANOS.percentile(0.5));
      metrics.put("getNsP99", RecordIndexMetrics.GET_NANOS.percentile(0.99));
      metrics.put("getNsP999", RecordIndexMetrics.GET_NANOS.percentile(0.999));
      metrics.put("putNsP50", RecordIndexMetrics.PUT_NANOS.percentile(0.5));
      metrics.put("putNsP99", RecordIndexMetrics.PUT_NANOS.percentile(0.99));
      metrics.put("snapshotNsP50", RecordIndexMetrics.SNAPSHOT_NANOS.percentile(0.5));
      metrics.put("snapshotNsP99", RecordIndexMetrics.SNAPSHOT_NANOS.percentile(0.99));
      metrics.put("snapshots", RecordIndexMetrics.SNAPSHOT_NANOS.count());
      Map<String, Object> cdf = Maps.newLinkedHashMap();
      for (double quantile : CDF_QUANTILES) {
        cdf.put(String.valueOf(quantile), RecordIndexMetrics.GET_NANOS.percentile(quantile));
      }

      metrics.put("getNsCdf", cdf);
      metrics.putAll(s3Metrics());
      Map<String, Long> counters = RecordIndexMetrics.counters();
      metrics.putAll(counters);
      long cacheLookups = counters.get("cacheHits") + counters.get("cacheMisses");
      metrics.put(
          "cacheHitRate", cacheLookups > 0 ? counters.get("cacheHits") / (double) cacheLookups : 0);
      return metrics;
    }

    private void awaitCheckpoints(int count) throws InterruptedException {
      int target = completedCheckpoints.get() + count;
      while (running && completedCheckpoints.get() < target) {
        Thread.sleep(5);
      }
    }

    @Override
    public void cancel() {
      this.running = false;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      lastCheckpoint.set(checkpointId);
      completedCheckpoints.incrementAndGet();
    }
  }

  /** Emits each key once in the given encoding, then idles until cancelled. */
  private static class KeySource implements SourceFunction<SerializedEqualityValues> {
    private static final AtomicBoolean EMITTED_ALL = new AtomicBoolean();
    private static final byte[] TABLE_ID =
        DynamicIndexDvKeys.prefix(DynamicIndexDvKeys.tableId(UUID.randomUUID(), "main"));

    /** Key format 1: the table name and branch in front of the equality key. */
    private static SerializedEqualityValues namePrefixed(SerializedEqualityValues key) {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (DataOutputStream out = new DataOutputStream(bytes)) {
        out.writeUTF("default.events");
        out.writeUTF("main");
        out.write(key.data());
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }

      return new SerializedEqualityValues(bytes.toByteArray());
    }

    private static final StructType INT_KEY =
        StructType.of(NestedField.required(1, "id", IntegerType.get()));
    private static final StructType LONG_KEY =
        StructType.of(NestedField.required(1, "id", LongType.get()));
    private static final StructType STRING_KEY =
        StructType.of(NestedField.required(1, "id", StringType.get()));

    private final String encoding;
    private final int keys;
    private volatile boolean running = true;

    KeySource(String encoding, int keys) {
      this.encoding = encoding;
      this.keys = keys;
    }

    static SerializedEqualityValues encode(String encoding, int id) {
      StructLikeSerializer serializer = new StructLikeSerializer();
      return switch (encoding) {
        case "int" -> namePrefixed(serializer.serializeKey(new Single(id), INT_KEY));
        case "int-no-table" -> serializer.serializeKey(new Single(id), INT_KEY);
        case "int-table-id" ->
            DynamicIndexDvKeys.compose(TABLE_ID, serializer.serializeKey(new Single(id), INT_KEY));
        case "long" -> namePrefixed(serializer.serializeKey(new Single((long) id << 20), LONG_KEY));
        case "uuid" -> namePrefixed(serializer.serializeKey(new Single(uuid(id)), STRING_KEY));
        case "uuid-hash64" ->
            new SerializedEqualityValues(
                Arrays.copyOf(
                    Hashing.murmur3_128()
                        .hashBytes(
                            namePrefixed(serializer.serializeKey(new Single(uuid(id)), STRING_KEY))
                                .data())
                        .asBytes(),
                    8));
        default -> throw new IllegalArgumentException(encoding);
      };
    }

    private static String uuid(int id) {
      return new UUID(new Random(id).nextLong(), id).toString();
    }

    @Override
    public void run(SourceContext<SerializedEqualityValues> ctx) throws Exception {
      for (int id = 0; id < keys && running; id++) {
        SerializedEqualityValues key = encode(encoding, id);
        synchronized (ctx.getCheckpointLock()) {
          ctx.collect(key);
        }
      }

      EMITTED_ALL.set(true);
      while (running) {
        Thread.sleep(10);
      }
    }

    @Override
    public void cancel() {
      this.running = false;
    }
  }

  /** A one-field struct for key serialization. */
  private record Single(Object value) implements StructLike {
    @Override
    public int size() {
      return 1;
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      return javaClass.cast(value);
    }

    @Override
    public <T> void set(int pos, T newValue) {
      throw new UnsupportedOperationException();
    }
  }

  /** Stores a packed (file id, position) per key, like the index. */
  private static class StoreLocation
      extends KeyedProcessFunction<SerializedEqualityValues, SerializedEqualityValues, Long> {
    private transient ValueState<Long> location;
    private transient long counter;

    @Override
    public void open(OpenContext openContext) {
      this.location =
          getRuntimeContext().getState(new ValueStateDescriptor<>("location", Types.LONG));
    }

    @Override
    public void processElement(SerializedEqualityValues key, Context ctx, Collector<Long> out)
        throws IOException {
      location.update(((long) (counter / 1000) << 32) | (counter % 1000));
      counter++;
    }
  }
}
