#!/bin/bash

USER=$1 # Enter your netid
SUSPICION=$2
SIMULTANEOUS=$3
DURATION=6

REPO="fa26_cs425_.group-mp_.team-61"

bash ~/$REPO/mp1/scripts/deploy_mp.sh $USER

cd ~/$REPO/mp2/

bash ./scripts/deploy_mp.sh $USER

if [[ $SUSPICION -eq 1 ]]; then
    VM=0 go run ./cli/run_cmd.go "switch suspect"
fi

for ((i=0; i<SIMULTANEOUS; i++)); do
    { bash ./scripts/kill_mp.sh $USER $((10-i)); echo "Killed VM $((10-i)) at $(date +%Y/%m/%d_%H:%M:%S)"; } &
done
wait

sleep $DURATION

printf "grep failed\nexit\n" | go run ~/$REPO/mp1/client/main.go

bash ./scripts/kill_mp.sh $USER

bash ~/$REPO/mp1/scripts/kill_mp.sh $USER
