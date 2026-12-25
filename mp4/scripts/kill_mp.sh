#!/bin/bash

# Usage: bash ./kill_mp.sh <net_id> <vm_number> <reset>

USER=$1 # Enter your netid
VM=$2
RESET=$3
REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp4/scripts/dkvs/kill_dkvs.sh $USER $VM $RESET
bash ~/$REPO/mp4/scripts/rainstorm/kill_rainstorm.sh $USER $VM
