#!/bin/bash

# Usage: bash ./kill_mp.sh <netid> <vm_number> <reset>

USER=$1 # Enter your netid
VM=$2
REPO="fa26_cs425_.group-mp_.team-61"

echo "Started rainstorm teardown"

if [[ $VM -eq 0 || $VM -eq 1 ]]; then
    (cd ~/$REPO/mp4 && VM=1 PORT=4249 go run ./cli/run_cmd.go "terminate_run" > /dev/null 2> /dev/null)
fi

for i in {1..10}; do
    if [[ $VM -ne 0 && $VM -ne $i ]]; then
        continue
    fi

    printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $i
    ssh -T $vm << EOF &
    for pid in \$(pgrep -f "^./rainstorm"); do
        kill \$pid > /dev/null
        echo Killed \$pid in VM $i
    done
    cd $REPO
    git reset --hard > /dev/null 2> /dev/null
    git clean -fd > /dev/null 2> /dev/null
    git pull > /dev/null 2> /dev/null
EOF
done
wait

echo "Finished rainstorm teardown"
