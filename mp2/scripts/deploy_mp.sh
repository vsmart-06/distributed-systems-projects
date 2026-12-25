#!/bin/bash

# Usage: bash ./deploy_mp.sh <net_id> <optional vm_number> <optional client>

USER=$1 # Enter your netid
VM=$2
REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp2/scripts/kill_mp.sh $USER $VM
bash ~/$REPO/mp2/scripts/run_mp.sh $USER $VM
