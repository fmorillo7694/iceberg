#!/bin/zsh
# POC: the 10M S3 sweep, one cell at a time. Aborts when the data volume has under 10 GB free.
# env: SKIP (regex of cell labels already done), RIB_S3_BUCKET, RIB_S3_CRED_COMMAND (see run-s3-cell.sh), RIB_UPDATES (default 50000)
cd "$(dirname $0)/../.."
export RIB_UPDATES=${RIB_UPDATES:-50000}
N=poc-notes/record-index-benchmark
cell() {
  [[ -n $SKIP && $2 =~ $SKIP ]] && return
  local free_gb=$(df -g /System/Volumes/Data | awk 'NR==2{print $4}')
  if (( free_gb < 10 )); then echo "ABORT: ${free_gb} GB free" >&2; exit 3; fi
  echo "$(date +%H:%M:%S) start $2 (free ${free_gb} GB)"
  local kind=$1; shift
  local log=${KIROCREW_SCRATCH:-/tmp}/sweep-$1.log rc
  if [[ $kind == s3 ]]; then $N/run-s3-cell.sh "$@" > $log 2>&1; else $N/run-cell.sh "$@" > $log 2>&1; fi
  rc=$?
  echo "$(date +%H:%M:%S) end $1 exit $rc"
}
K=10000000 S=100
for dv in false true; do
  t=nodv; [[ $dv == true ]] && t=dv
  cell local A-$K-$t-u50k $K index-dv $dv $S
done
cell s3 B-$K-nodv-u50k $K iceberg-record-index false $S
cell s3 C-$K-hot99-u50k $K iceberg-record-index-cached false $S 500000 0.99 10000
cell s3 C-$K-hot95-u50k $K iceberg-record-index-cached false $S 500000 0.95 10000
cell s3 C-$K-hot90-u50k $K iceberg-record-index-cached false $S 500000 0.9 10000
cell s3 C-$K-hot50-u50k $K iceberg-record-index-cached false $S 500000 0.5 10000
cell s3 C-$K-nodv-u50k $K iceberg-record-index-cached false $S 500000
cell s3 B-$K-dv-u50k $K iceberg-record-index true $S
cell s3 C-$K-hot90-dv-u50k $K iceberg-record-index-cached true $S 500000 0.9 10000
echo sweep done
