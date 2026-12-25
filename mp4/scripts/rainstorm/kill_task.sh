#!/bin/bash

# Usage: bash ./kill_task.sh <netid> <vm_number> <pid>

USER=$1 # Enter your netid
VM=$2
PID=$3

printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $VM
ssh -T $vm << EOF
    if [[ \$(ps -o comm= -p $PID) != rainstorm-task* ]]; then
        echo "PID $PID in VM $VM is not a rainstorm task"
        exit 1
    fi
    kill -9 $PID && echo "Killed task $PID in VM $VM"
EOF
