#!/bin/bash
# Usage: bash sp_run.sh <label> <Nstages> <M> <op1> <args1> ... <input_file> <dest> <once> <autoscale> <rate>
# Operators are given by name and the input by filename, as for RainStorm; prints label,output_rows,seconds,rows_per_sec
LABEL=$1; shift
cd ~/fa26_cs425_.group-mp_.team-61/mp4
ARGS=("$@")
NST=${ARGS[0]}
for ((s = 0; s < NST; s++)); do
  ARGS[$((2 + 2*s))]="operators/executables/${ARGS[$((2 + 2*s))]}"
  ARGS[$((3 + 2*s))]="${ARGS[$((3 + 2*s))]% stateful}"
done
IN=$((2 + 2*NST)); ARGS[$IN]="data/${ARGS[$IN]}"
ARGS[$((IN + 1))]="/out/${ARGS[$((IN + 1))]}"

OUT=$(timeout 1800 ~/spark/bin/spark-submit scripts/spark/spark_job.py "${ARGS[@]}" 2>/dev/null)
S=$(echo "$OUT" | grep '^SUMMARY')
if [ -z "$S" ]; then echo "$LABEL,FAILED,,"; echo "$OUT" | tail -5 >&2; exit 1; fi
ROWS=$(echo "$S" | grep -o 'output_rows=[0-9]*' | cut -d= -f2)
SECS=$(echo "$S" | grep -o 'seconds=[0-9.]*' | cut -d= -f2)
RPS=$(echo "$S" | grep -o 'output_rows_per_sec=[0-9.]*' | cut -d= -f2)
echo "$LABEL,$ROWS,$SECS,$RPS"
