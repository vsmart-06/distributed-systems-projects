#!/bin/bash

USER=$1 # Enter your netid
RR=$2
R=$3
W=$4
BYTES=$5
CONCURRENT=$6
DURATION=$7
PRELOAD=$8

REPO="fa26_cs425_.group-mp_.team-61"

cd ~/$REPO/mp3/

if [[ $PRELOAD -ne 0 ]]; then
    bash ./scripts/deploy_mp.sh $USER 0 $PRELOAD
fi

if [[ $RR -eq 1 ]]; then
    VM=0 ./cli/run_cmd "consistency_mode eventual-RR"
else
    VM=0 ./cli/run_cmd "consistency_mode eventual-noRR"
fi

VM=0 ./cli/run_cmd "set_R $R"
VM=0 ./cli/run_cmd "set_W $W"

workload() {
    RANDOM=$BASHPID
    while true; do
        if (( RANDOM % 100 == 0 )); then
            KEY=$(( 10 + ((RANDOM * 32768 + RANDOM) % 99990) ))
        else
            KEY=$(( RANDOM % 10 ))
        fi

        PG=$(( RANDOM % (2) ))

        V=$(( RANDOM % (10) + 1 ))
        if [[ $PG -eq 0 ]]; then
            F="workload_$BASHPID"
            head -c $BYTES /dev/urandom > ./cli/data/$F
            USER=$USER VM=$V ./cli/run_cmd "put $KEY $F"
            rm -f ./cli/data/$F
        else
            USER=$USER VM=$V ./cli/run_cmd "get $KEY temp.txt"
        fi
    done
}

if [[ $PRELOAD -ne 0 ]]; then
    echo "Starting preload"

    USER=$USER VM=1 ./cli/run_cmd "preload 0 100000 1024"

    echo "Finished preload"
fi

echo "Starting workload"

> ./src/data/performance.log

set -m
PIDS=()
for ((i=0; i<CONCURRENT; i++)); do
    workload &
    PIDS+=($!)
done

sleep $DURATION

for ((i=0; i<CONCURRENT; i++)); do
    kill -- -${PIDS[i]} 2> /dev/null
done
wait 2> /dev/null
set +m

echo "Finished workload"

./cli/run_cmd "performance"
