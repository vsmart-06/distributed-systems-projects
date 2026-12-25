#!/bin/bash

# Usage: bash ./deploy_mp.sh <net_id> <optional vm_number> <optional client>

USER=$1 # Enter your netid
VM=$2
CLIENT=$3
REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp1/scripts/kill_mp.sh $USER $VM
bash ~/$REPO/mp1/scripts/run_mp.sh $USER $VM

if [[ $CLIENT -ne 0 ]]; then
    printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $CLIENT
    ssh -tt $vm "cd $REPO/mp1/client && go build -o grep_client && ./grep_client"
fi