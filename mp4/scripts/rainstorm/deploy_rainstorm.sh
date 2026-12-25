#!/bin/bash

# Usage: bash ./deploy_mp.sh <net_id> <vm_number> <reset>

USER=$1 # Enter your netid
VM=$2
REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp4/scripts/rainstorm/kill_rainstorm.sh $USER $VM
bash ~/$REPO/mp4/scripts/rainstorm/run_rainstorm.sh $USER "${@:3}"
