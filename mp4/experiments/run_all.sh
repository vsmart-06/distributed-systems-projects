#!/bin/bash
# Usage: bash run_all.sh <netid>
# Runs the 24 timed experiments (4 apps x 2 systems x 3 runs) on VM1 with DKVS, Spark and HDFS running.
# Results are appended to ~/experiment_results.csv during the runs (deploys run git clean on VM1),
# then copied to mp4/experiments/raw_results.csv at the end.
export NETID=${1:?usage: bash run_all.sh <netid>}
S=$(cd "$(dirname "$0")" && pwd)
REPO=~/fa26_cs425_.group-mp_.team-61
OUT=~/experiment_results.csv
RATE=3000
LINES=200000
[ -f $OUT ] || echo "dataset,app,system,run,tasks_per_stage,input_rate,input_lines,output_rows,seconds,output_rows_per_sec" > $OUT

APPS=(
  "GHCN|app1|ghcn_200k.csv|app1_stage1|PRCP|app1_stage2|0 stateful"
  "GHCN|app2|ghcn_200k.csv|app2_stage1|TMAX|app2_stage2|TMAX"
  "JHU|app1|jhu_200k.csv|app1_stage1|Deaths|app1_stage2|6 stateful"
  "JHU|app2|jhu_200k.csv|app2_stage1|US|app2_stage2|US"
)

for a in "${APPS[@]}"; do
  IFS='|' read -r ds app file op1 arg1 op2 arg2 <<< "$a"
  for run in 1 2 3; do
    for sys in RainStorm Spark; do
      dest="exp_${ds,,}_${app}_${sys,,}_${run}"
      if [ $sys = RainStorm ]; then
        r=$(cd ~ && bash $S/rs_run.sh x 2 3 $op1 "$arg1" $op2 "$arg2" $file $dest false false $RATE)
        bash $REPO/mp4/scripts/rainstorm/kill_rainstorm.sh $NETID 0 > /dev/null 2>&1
      else
        r=$(bash $S/sp_run.sh x 2 3 $op1 "$arg1" $op2 "$arg2" $file $dest false false $RATE)
      fi
      echo "$ds,$app,$sys,$run,3,$RATE,$LINES,${r#x,}" >> $OUT
      echo "$(date +%T) $ds,$app,$sys,$run,${r#x,}"
    done
  done
done
cp $OUT $REPO/mp4/experiments/raw_results.csv
echo DONE
