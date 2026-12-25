#!/bin/bash

# Usage: bash ./run_mp.sh <netid> <vm_number> <reset>

USER=$1 # Enter your netid
VM=$2
RESET=$3
REPO="fa26_cs425_.group-mp_.team-61"

echo "Started dkvs startup"

if [[ $VM -le 1 ]]; then
    printf -v vm "$USER@fa26-cs425-6101.cs.illinois.edu"
    ssh -T $vm << EOF
        cd $REPO
        git reset --hard > /dev/null 2> /dev/null
        if [[ $RESET -ne 0 ]]; then
            git clean -fdx > /dev/null 2> /dev/null
        else
            git clean -fd > /dev/null 2> /dev/null
        fi
        git pull > /dev/null 2> /dev/null
        cd mp4/src/dkvs/
        go build -o dkvs-node
        INTRODUCER=1 VM=1 ./dkvs-node > /dev/null 2> /dev/null &
        echo "Started server in VM 1, PID: \$!"

        cd ../../cli/
        go build -o mp4-cli
        echo "Built MP4 CLI"
EOF
fi

for i in {2..10}; do
    if [[ $VM -ne 0 && $VM -ne $i ]]; then
        continue
    fi

    printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $i
    ssh -T $vm << EOF &
        cd $REPO
        git reset --hard > /dev/null 2> /dev/null
        if [[ $RESET -ne 0 ]]; then
            git clean -fdx > /dev/null 2> /dev/null
        else
            git clean -fd > /dev/null 2> /dev/null
        fi
        git pull > /dev/null 2> /dev/null
        cd mp4/src/dkvs/
        go build -o dkvs-node
        VM=$i ./dkvs-node > /dev/null 2> /dev/null &
        echo "Started server in VM $i, PID: \$!"

        cd ../../cli/
        go build -o mp4-cli
        echo "Built MP4 CLI"
EOF
done
wait

echo "Finished dkvs startup"
