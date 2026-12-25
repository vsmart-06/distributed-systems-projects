#!/bin/bash

# Usage: bash ./run_mp.sh <net_id> <vm_number> <reset>

USER=$1 # Enter your netid
VM=$2
RESET=$3
REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp4/scripts/dkvs/run_dkvs.sh $USER $VM $RESET
bash ~/$REPO/mp4/scripts/rainstorm/run_rainstorm.sh $USER "${@:4}"
