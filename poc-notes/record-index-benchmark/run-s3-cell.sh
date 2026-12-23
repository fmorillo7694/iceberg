#!/bin/zsh
# POC: one S3 cell of the record index benchmark; same cells as run-cell.sh, with the record index
# files on S3 (BenchS3FileIO, counting every request). The table and the savepoint stay local.
# usage: run-s3-cell.sh LABEL KEYS MODE DV SHARDS [CACHE_PER_SUBTASK] [HOT_FRACTION] [HOT_KEYS]
# env: RIB_S3_BUCKET (required), RIB_S3_PREFIX (default record-index), RIB_S3_REGION (eu-west-3),
#      RIB_S3_CRED_COMMAND (command printing credential_process JSON; default AWS credential chain)
# Writes flink/v2.3/flink/build/reports/record-index-benchmark/s3/LABEL.json.
export RIB_LABEL=s3/$1 RIB_KEYS=$2 RIB_MODE=$3 RIB_DV=$4 RIB_SHARDS=$5
export RIB_CACHE_SIZE=${6:-500000} RIB_HOT_FRACTION=${7:-0} RIB_HOT_KEYS=${8:-100000}
export AWS_REGION=${RIB_S3_REGION:-eu-west-3}
export RECORD_INDEX_LOCATION=s3://${RIB_S3_BUCKET:?}/${RIB_S3_PREFIX:-record-index}/$1
export RECORD_INDEX_IO_IMPL=org.apache.iceberg.flink.sink.recordindex.BenchS3FileIO
[[ -n "$RIB_S3_CRED_COMMAND" ]] && export RECORD_INDEX_CRED_COMMAND=$RIB_S3_CRED_COMMAND
./gradlew -I poc-notes/record-index-benchmark/heap.init.gradle -DflinkVersions=2.3 -DsparkVersions= -DkafkaVersions= --max-workers=2 --no-build-cache \
  :iceberg-flink:iceberg-flink-2.3:test --rerun \
  --tests "org.apache.iceberg.flink.sink.dynamic.DynamicIndexDvBenchmark.recordIndex"
