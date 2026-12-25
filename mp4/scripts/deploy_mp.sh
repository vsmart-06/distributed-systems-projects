#!/bin/bash

# Usage: bash ./deploy_mp.sh <net_id> <vm_number> <reset> <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> … <opNstages_exe> <opNstages_args> <input_src_file> <DKVS_dest_file> <exactly_once:true|false> <autoscale_enabled:true|false> -<INPUT_RATE> <LW> <HW>

USER=$1 # Enter your netid
VM=$2
RESET=$3
REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp4/scripts/dkvs/deploy_dkvs.sh $USER $VM $RESET
bash ~/$REPO/mp4/scripts/rainstorm/deploy_rainstorm.sh $USER $VM "${@:4}"
