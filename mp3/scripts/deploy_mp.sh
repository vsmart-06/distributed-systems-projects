#!/bin/bash

# Usage: bash ./deploy_mp.sh <net_id> <vm_number> <reset>

USER=$1 # Enter your netid
VM=$2
RESET=$3
REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp3/scripts/kill_mp.sh $USER $VM $RESET
bash ~/$REPO/mp3/scripts/run_mp.sh $USER $VM $RESET

go build -o ~/$REPO/mp3/cli/run_cmd ~/$REPO/mp3/cli/run_cmd.go
