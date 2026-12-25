#!/bin/bash

# Usage: bash ./run_mp.sh <netid> <optional vm_number>

USER=$1 # Enter your netid
VM=$2
REPO="fa26_cs425_.group-mp_.team-61"

echo "Started startup"

if [[ $VM -le 1 ]]; then
    printf -v vm "$USER@fa26-cs425-6101.cs.illinois.edu"
    ssh -T $vm << EOF
        cd $REPO
        git reset --hard > /dev/null 2> /dev/null
        git clean -fd > /dev/null 2> /dev/null
        git pull > /dev/null 2> /dev/null
        cd mp2/src/
        go build -o group_membership
        INTRODUCER=1 VM=1 ./group_membership > /dev/null 2> /dev/null &
        echo "Started server in VM 1, PID: \$!"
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
        git clean -fdx > /dev/null 2> /dev/null
        git pull > /dev/null 2> /dev/null
        cd mp2/src/
        go build -o group_membership
        VM=$i ./group_membership > /dev/null 2> /dev/null &
        echo "Started server in VM $i, PID: \$!"
EOF
done
wait

echo "Finished startup"
