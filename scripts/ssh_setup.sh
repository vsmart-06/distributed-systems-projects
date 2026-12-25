#!/bin/bash

ssh-keygen -t ed25519

USER=$1 # Enter your netid

x=$2 # Change number depending on which VM

for i in {1..10}; do
    if [[ $i -ne $x ]]; then
        printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $i
        ssh-copy-id $vm
    fi
done
