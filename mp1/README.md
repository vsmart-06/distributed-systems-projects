# CS 425 (fa26) repo for .group-mp_.team-61

- NetID: amey2, GitHub username: [@amey-gupt](https://github.com/amey-gupt), Name: Amey Gupta
- NetID: srv7, GitHub username: [@vsmart-06](https://github.com/vsmart-06), Name: Srivishnu Vusirikala

## Description

We designed a highly efficient distributed grep system. One client VM has the opportunity to accept grep commands to survey the log files of all the VMs. We spawn a server on each vm which runs the grep command it receives from the client and returns only the grep results to the client. This way, the client does not have to process all the log files and can distribute the work. The client runs the grep commands on the servers concurrently to minimize latency.

*This assumes passwordless SSH between all VMs has been set up.*

*Make sure the SSH key for your system is present in Github and the repository is cloned and up to date on all VMs. Also the correct NetID should be entered in all necessary scripts and test files*

## How to Run Grep on VM Logs

```console
cd ~/fa26_cs425_.group-mp_.team-61/mp1

bash ./scripts/deploy_mp.sh <net-id>

cd client

go run main.go
```

## How to Run Distributed Unit Tests

In the VM you would like to run the unit tests:

```console
cd ~/fa26_cs425_.group-mp_.team-61/mp1

bash ./scripts/deploy_mp.sh <net-id>

cd client

USER=<net-id> go test # add the -v flag for verbose output
```

## How to Run Local Unit Tests

```console
cd ~/fa26_cs425_.group-mp_.team-61/mp1/server

USER=<net-id> go test # add the -v flag for verbose output
```

## Scripts

1. `kill_mp.sh <net-id> <optional vm-number>`: If VM number is specified, will kill the server on the VM, otherwise kills servers on all VMs

2. `run_mp.sh <net-id> <optional vm-number>`: If VM number is specified, will start the server on the VM, otherwise starts servers on all VMs

3. `deploy_mp.sh <net-id> <optional vm-number 1> <optional vm-number 2>`: If VM number 1 is specified, will kill any existing servers on the VM and starts a new server, otherwise, kills and starts servers on all VMs. Second VM number can be used to start a client on the desired VM