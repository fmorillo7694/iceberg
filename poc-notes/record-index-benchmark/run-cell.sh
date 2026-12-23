#!/bin/zsh
# POC: one cell of the record index benchmark (DynamicIndexDvBenchmark.recordIndex), in-JVM.
# env RIB_UPDATES caps upserts per phase (default keys/10)
# usage: run-cell.sh LABEL KEYS MODE DV SHARDS [CACHE_PER_SUBTASK] [HOT_FRACTION] [HOT_KEYS]
# MODE: index-dv (A) | iceberg-record-index (B) | iceberg-record-index-cached (C)
# Writes flink/v2.3/flink/build/reports/record-index-benchmark/LABEL.json. --rerun is required:
# environment variables are not task inputs, so without it Gradle may reuse another cell's result.
export RIB_LABEL=$1 RIB_KEYS=$2 RIB_MODE=$3 RIB_DV=$4 RIB_SHARDS=$5
export RIB_CACHE_SIZE=${6:-500000} RIB_HOT_FRACTION=${7:-0} RIB_HOT_KEYS=${8:-100000}
./gradlew -I poc-notes/record-index-benchmark/heap.init.gradle -DflinkVersions=2.3 -DsparkVersions= -DkafkaVersions= --max-workers=2 --no-build-cache \
  :iceberg-flink:iceberg-flink-2.3:test --rerun \
  --tests "org.apache.iceberg.flink.sink.dynamic.DynamicIndexDvBenchmark.recordIndex"
