#!/bin/bash
# Usage: NETID=<netid> bash rs_run.sh <label> <rainstorm args...>   (DKVS_dest_file inside the args must be unique per run)
# Set FULL=1 to redeploy DKVS too (deploy_mp.sh with reset 0)
# Runs one RainStorm job, waits for it to drain, prints: label,output_rows,seconds,rows_per_sec
LABEL=$1; shift
REPO=fa26_cs425_.group-mp_.team-61
D=$REPO/mp4/src/rainstorm
NETID=${NETID:?set NETID}
LEADER=$NETID@fa26-cs425-6101.cs.illinois.edu
ARGS=("$@")
NST=${ARGS[0]}
DEST=${ARGS[$((2 + 2*NST + 1))]}

if [ -n "$FULL" ]; then
  bash ~/$REPO/mp4/scripts/deploy_mp.sh $NETID 0 0 "$@" > /dev/null 2>&1
else
  bash ~/$REPO/mp4/scripts/rainstorm/deploy_rainstorm.sh $NETID 0 "$@" > /dev/null 2>&1
fi
sleep 3
L=$(ssh -T $LEADER "ls -t $D/machine.*.1.-1.log | head -1")

DEADLINE=$((SECONDS + 900))
until ssh -T $LEADER "grep -q 'Task start: stage 0' $L && [ \$(grep -c 'Rate of task' $L) -gt 40 ] && [ \$(grep 'Rate of task' $L | tail -$((4*(NST*${ARGS[1]}+1))) | grep -vc ': 0.00') -eq 0 ]"; do
  if [ $SECONDS -gt $DEADLINE ]; then echo "$LABEL,FAILED,timeout,"; exit 1; fi
  sleep 3
done

START=$(ssh -T $LEADER "grep 'Task start: stage 0' $L | head -1 | cut -d' ' -f1")
LAST=""
while read -r host file; do
  t=$(ssh -T $NETID@$host "grep 'Output tuple' $file | tail -1 | cut -d' ' -f1")
  LAST="$LAST $t"
done < <(ssh -T $LEADER "grep 'Task start: stage $NST ' $L | sed -E 's/.*VM ([^,]*),.*audit file (.*)/\1 \2/'")
read -r shost sfile < <(ssh -T $LEADER "grep 'Task start: stage 0 ' $L | head -1 | sed -E 's/.*VM ([^,]*),.*audit file (.*)/\1 \2/'")
LAST="$LAST $(ssh -T $NETID@$shost "grep 'Source finished reading' $sfile | tail -1 | cut -d' ' -f1")"

cd ~/$REPO/mp4 && VM=1 PORT=4249 go run ./cli/run_cmd.go "final_stage_output $DEST" > /dev/null 2>&1
ROWS=$(wc -l < cli/data/$DEST)

python3 -I - "$LABEL" "$ROWS" "$START" $LAST << 'EOF'
import re, sys
from datetime import datetime
label, rows, start, *ends = sys.argv[1:]
def p(s):
    m = re.match(r"(.*T\d\d:\d\d:\d\d)(?:\.(\d+))?(.*)", s)
    return datetime.fromisoformat(m[1] + "." + (m[2] or "0").ljust(6, "0")[:6] + m[3])
ends = [p(e) for e in ends if e]
secs = (max(ends) - p(start)).total_seconds()
print(f"{label},{rows},{secs:.2f},{int(rows)/secs:.1f}")
EOF
