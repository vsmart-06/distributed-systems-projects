#!/bin/bash

USER=$1 # Enter your netid
VM=$2
A=$3
B=$4
REPO="fa26_cs425_.group-mp_.team-61"

if [[ $VM -eq 0 ]]; then
    cd ~/$REPO
    git reset --hard > /dev/null 2> /dev/null
    git clean -fdx > /dev/null 2> /dev/null
    git pull > /dev/null 2> /dev/null
    cd mp1/tests
    printf -v sstr '%s,%sp' $A $B
    sed -n $sstr test_bank.log > temp_file.log
    cat /dev/urandom | tr -dc 'a-zA-Z0-9' | fold -w 8 | head -n 1000 | paste -d ' ' - - - - - >> temp_file.log
    shuf temp_file.log > ../machine.0.log
    rm temp_file.log
else
    printf -v vm "$USER@fa26-cs425-61%02d.cs.illinois.edu" $VM

    ssh -T $vm << EOF
        cd ~/$REPO
        git reset --hard > /dev/null 2> /dev/null
        git clean -fd > /dev/null 2> /dev/null
        git pull > /dev/null 2> /dev/null
        cd mp1/tests
        printf -v sstr '%s,%sp' $A $B
        sed -n \$sstr test_bank.log > temp_file.log
        cat /dev/urandom | tr -dc 'a-zA-Z0-9' | fold -w 8 | head -n 1000 | paste -d ' ' - - - - - >> temp_file.log
        shuf temp_file.log > ../machine.$VM.log
        rm temp_file.log
EOF
fi
