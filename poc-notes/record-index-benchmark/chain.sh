#!/bin/bash
# waits for the phase 2 sweep, then runs phases 3 and 4
cd /opt/bench/v4-dv-writer-poc; source /opt/bench/env.sh
while pgrep -f cells-phase2 >/dev/null; do sleep 20; done
for p in 3 4; do
  poc-notes/record-index-benchmark/run-hybrid-sweep.sh poc-notes/record-index-benchmark/cells-phase$p.txt > /opt/bench/sweep$p.log 2>&1
done
