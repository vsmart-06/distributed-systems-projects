#!/bin/bash

# Usage: bash ./run_task.sh <netid> <vm_number> <task#> <run_id> <created>

USER=$1 # Enter your netid
VM=$2
TASK=$3
RUN=$4
CREATED=$5
REPO="fa26_cs425_.group-mp_.team-61"

echo "Started task startup"

printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $VM
ssh -T $vm << EOF
    cd $REPO
    cd mp4/src/rainstorm/
    go build -o rainstorm-task-$TASK
    VM=$VM TASK=$TASK RUN=$RUN CREATED=$CREATED ./rainstorm-task-$TASK > /dev/null 2> /dev/null &
    echo "Started task in VM $VM, PID: \$!"
EOF

echo "Finished task startup"
