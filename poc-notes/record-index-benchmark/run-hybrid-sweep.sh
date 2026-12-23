#!/bin/zsh
# POC: runs the cells of a cell file one at a time. Aborts when the data volume has under 10 GB free.
# usage: run-hybrid-sweep.sh CELLFILE   (env: SKIP regex of labels already done, plus env.sh settings)
# cell line: KIND LABEL KEYS MODE DV SHARDS CACHE_PER_SUBTASK DIST PHASES UPDATES   (KIND: s3 | local)
cd "$(dirname $0)/../.."
mkdir -p ${RIB_LOGS:-/opt/bench/logs}
grep -v '^#' $1 | while read kind label keys mode dv shards cache dist phases updates; do
  [[ -z $label ]] && continue
  [[ -n $SKIP && $label =~ $SKIP ]] && continue
  free_gb=$(df -k / | awk 'NR==2{print int($4/1048576)}')
  if (( free_gb < 10 )); then echo "ABORT: ${free_gb} GB free"; exit 3; fi
  echo "$(date +%H:%M:%S) start $label (free ${free_gb} GB)"
  export RIB_DIST=$dist RIB_PHASES=$phases RIB_UPDATES=$updates
  [[ $mode == *cached && $dist == zipf ]] && export RIB_WARM_OPS=${WARM:-100000} || export RIB_WARM_OPS=0
  log=${RIB_LOGS:-/opt/bench/logs}/$label.log
  if [[ $kind == s3 ]]; then
    poc-notes/record-index-benchmark/run-s3-cell.sh $label $keys $mode $dv $shards $cache > $log 2>&1
  else
    poc-notes/record-index-benchmark/run-cell.sh $label $keys $mode $dv $shards $cache > $log 2>&1
  fi
  echo "$(date +%H:%M:%S) end $label exit $?"
  grep '^RIB ' $log | tail -1 >> /opt/bench/results.jsonl
done
echo "sweep done"
