#!/bin/bash

USER=$1 # Enter your netid
DURATION=$2
SUSPICION=$3
DROP_RATE=$4

REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp1/scripts/deploy_mp.sh $USER

cd ~/$REPO/mp2/

bash ./scripts/deploy_mp.sh $USER

if [[ $SUSPICION -eq 1 ]]; then
    VM=0 go run ./cli/run_cmd.go "switch suspect"
fi

if [[ $DROP_RATE -ne 0 ]]; then
    VM=0 go run ./cli/run_cmd.go "set_drop_rate $DROP_RATE"
fi

sleep $DURATION

printf "grep failed\nexit\n" | go run ~/$REPO/mp1/client/main.go

bash ./scripts/kill_mp.sh $USER

bash ~/$REPO/mp1/scripts/kill_mp.sh $USER
