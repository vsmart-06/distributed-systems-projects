# CS 425 (fa26) repo for .group-mp_.team-61

- NetID: amey2, GitHub username: [@amey-gupt](https://github.com/amey-gupt), Name: Amey Gupta
- NetID: srv7, GitHub username: [@vsmart-06](https://github.com/vsmart-06), Name: Srivishnu Vusirikala

## Description

We designed a highly efficient distributed failure detector system. One VM acts as an introducer for the network and all other VMs enter the network using this node. Once in the network, each node gossips its heartbeat to the network. It randomly chooses 3 other nodes in the network and sends its entire membership list, where it is merged with the recipient. Since every node gossips its membership list like this, the true membership list is shared across the network with high probability. Whenever a node detects another node as failed, it will update this status in its membership list and other nodes will also update their membership lists when they see this failed status or if it times out on their system as well. Suspicion is implemented by marking a node as suspect if the failure timeout expires, and then if it doesn’t receive an alive message regarding the suspect node within a suspect timeout, it will mark it as failed. We reuse heartbeat counters as incarnation numbers here because a node can only increment its own heartbeat counter, and by sending out an increased heartbeat counter with every alive message in every heartbeat is the same as incrementing an incarnation number when it finds out that it was suspected.

*This assumes passwordless SSH between all VMs has been set up.*

*Make sure the SSH key for your system is present in Github and the repository is cloned and up to date on all VMs. Also the correct NetID should be entered in all necessary scripts and test files*

*As permitted in the specifications, we have fixed the introducer to be VM=1*

## How to Run Distributed Group Membership

```console
cd ~/fa26_cs425_.group-mp_.team-61/mp2

bash ./scripts/deploy_mp.sh <net-id> #This will initialize distributed group membership with all the known VMs. If only wanting to add one at a time (must start with introducer), run: bash ./scripts/deploy_mp.sh <net-id> <optional vm-number>
```

## Command-Line Commands
1. `VM=<vm-number> go run ./cli/run_cmd.go list_mem`: If VM number is not 0, will list the membership list on the VM, otherwise will list the membership list for all VMs in group

2. `VM=<vm-number> go run ./cli/run_cmd.go list_self`: If VM number is not 0, will list the process ID for VM, otherwise will list the process ID for all VMs in group

3. `VM=<vm-number> go run ./cli/run_cmd.go leave`: Process runnning on VM will voluntarily leave the group (different from a failure)

4. `VM=<vm-number> go run ./cli/run_cmd.go display_suspects`: If VM number is not 0, will list all processes VM ever suspected along with the time at which VM suspected the process (since Pi launched), otherwise will list all processes each VM ever suspected along with the time at which each VM suspected the process (since Pi launched) for all VMs in group. 

5. `VM=0 go run ./cli/run_cmd.go "switch suspect"`: enable suspicion

6. `VM=0 go run ./cli/run_cmd.go "switch nosuspect"`: disable suspicion

7. `VM=<vm-number> go run ./cli/run_cmd.go display_protocol`: If VM number is not 0, show whether suspicion is enabled or disabled for VM, otherwise will show whether suspicion is enabled or disabled for all VMs

8. `VM=0 go run ./cli/run_cmd.go "set_drop_rate <perecent>"`: artificially simulate a specific message drop rate

9. `kill_mp.sh <net-id> <optional vm-number>`: If VM number is specified, will kill the server on the VM, otherwise kills servers on all VMs (Simulates Failure)

10. `run_mp.sh <net-id> <optional vm-number>`: If VM number is specified, will start the server on the VM, otherwise starts servers on all VMs (Simulates Joining The Group)

11. `deploy_mp.sh <net-id> <optional vm-number 1> <optional vm-number 2>`: If VM number 1 is specified, will kill any existing servers on the VM and starts a new server, otherwise, kills and starts servers on all VMs. Second VM number can be used to start a client on the desired VM (Simulates Fail Then Joining The Group)