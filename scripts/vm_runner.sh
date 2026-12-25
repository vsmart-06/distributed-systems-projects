#!/bin/bash

USER=$1 # Enter your netid

for i in {1..10}; do
    printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $i
    ssh -t $vm ""
done