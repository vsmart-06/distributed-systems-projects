#!/bin/bash

# Usage: bash ./run_task.sh <netid> <vm_number> <task#>

USER=$1 # Enter your netid
REPO="fa26_cs425_.group-mp_.team-61"

QUOTED_ARGS=$(printf '%q ' "${@:2}")

echo "Started rainstorm startup"

ssh -T "$USER@fa26-cs425-6101.cs.illinois.edu" << EOF
    cd $REPO
    git reset --hard > /dev/null 2> /dev/null
    git clean -fd > /dev/null 2> /dev/null
    git pull > /dev/null 2> /dev/null
    cd mp4/src/rainstorm/
    go build -o rainstorm-leader
    INTRODUCER=1 VM=1 TASK=-1 USER=$USER ./rainstorm-leader $QUOTED_ARGS > /dev/null 2> /dev/null &
    echo "Started rainstorm leader in VM 1, PID: \$!"
EOF

echo "Finished rainstorm startup"
