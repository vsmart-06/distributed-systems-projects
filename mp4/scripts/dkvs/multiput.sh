#!/bin/bash

USER=$1 # Enter your netid
VM=$2
KEY=$3
BYTES=$4
REPO="fa26_cs425_.group-mp_.team-61"

printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $VM

ssh -T $vm << EOF
    cd $REPO/mp4/cli/
    head -c $BYTES /dev/random > ./data/multiput
    VM=$VM go run ./run_cmd.go "put $KEY multiput" > /dev/null 2> /dev/null
    rm ./data/multiput
EOF
