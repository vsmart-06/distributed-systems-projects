#!/bin/bash

# Usage: bash ./run_mp.sh <netid> <optional vm_number>

USER=$1 # Enter your netid
VM=$2
REPO="fa26_cs425_.group-mp_.team-61"

echo "Started startup"
for i in {1..10}; do
    if [[ $VM -ne 0 && $VM -ne $i ]]; then
        continue
    fi

    printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $i
    ssh -T $vm << EOF &
        cd $REPO
        git reset --hard > /dev/null 2> /dev/null
        git clean -fd > /dev/null 2> /dev/null
        git pull > /dev/null 2> /dev/null
        cd mp1
        # mv ./logs/machine.$i.log .
        # rm -rf logs
        cd server
        go build -o grep_server
        ./grep_server >> ./server.log 2>> ./server.log &
        echo "Started server in VM $i, PID: \$!"
EOF
done
wait
echo "Finished startup"
