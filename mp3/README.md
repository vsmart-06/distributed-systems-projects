# CS 425 (fa26) repo for .group-mp_.team-61

- NetID: amey2, GitHub username: [@amey-gupt](https://github.com/amey-gupt), Name: Amey Gupta
- NetID: srv7, GitHub username: [@vsmart-06](https://github.com/vsmart-06), Name: Srivishnu Vusirikala

## Description / Design

We designed a highly efficient Distributed Key-Value Store (DKVS) system. For consistent hashing, we use sha1 hash function mod 2^M (default M=10) to map machines (nodes) and keys to points on a ring of size 2^M (we chose M=10 since it gives us no collisions among our 10 VMs). Following a Cassandra style system, each node stores a full membership list for O(1) hops. At each node, to store the assigned key-value pairs, we save the value (bytes) in a file named the key. Then in a node’s working memory, we save a dictionary of keys present on the node mapping to the version number of the value. For versioning, we leveraged (timestamp (coordinator local for eventual consistency), coordinator vm number) pairs cleverly by encoding a version number as timestamp*100 + vm_num. To handle node failures, since we assume a fail-recover model, we set suspicion to be effectively infinite to retain the failed node on all nodes’ membership lists and we make data durable by storing a persistent state. Values already persist on disk since they are saved as files, but keys to version number mappings and consistency state variables are stored to disk on every change to them before the write is acknowledged. Upon recovering, the node loads its persisted state values to working memory, does not rejoin through the introducer, and adopts its original node id. Since all the other nodes are still sending gossip to its original node id, it is able to rebuild its own membership list and we update recovered node’s heartbeat with max of its heartbeat and other nodes’ records of its heartbeat, keeping its ring position like it never left. Each of the 3 consistency modes follow a unique get and put key-value pair process. For strong consistency, we need to provide linearizability, which is why we utilized the ABD algorithm. Since all operations on a given key are totally ordered, for a put operation, we first perform get on a key and once quorum of the nodes expected to have replicas ack, we grab the max version number. Now given puts require quorum of successful write acks, we know a quorum of successful reads now are guaranteed to contain the latest version number. Therefore, to maintain consistency, we add plus one to the found max version number and perform puts with this guaranteed larger version number on nodes expected to have replicas, and only once majority of them ack successful writes, we confirm successful overall put operation with strong consistency. For a get operation in strong consistency, once quorum of the nodes expected to have replicas ack, we grab the max version number. Then we write this value back to the replicas till majority ack to guarantee subsequent get will return a value at least as recent as the value returned by the current get. Now for eventual consistency, we have two modes: no-read repair and read repair. For general eventual consistency, the version number depends on the coordinator local timestamps and vm number, and we use configurable R and W variables for ack thresholds instead of the quorum used in strong consistency. In both eventual modes, a put key-value operation uses the derived version number and is sent to all reachable replicas and is marked complete once W replicas ack they have written to node, while rest happen in background. A get operation returns the highest version from the first R responses, with the latest version number replica returned. Since the read set R might not intersect with the latest write set, it might not have the most up to date value with no read repair. But with read repair, on every get operation, after replying to the client, we grab the max value from all accessible replicas and updated the nodes with outdated replicas using our version number. However, since there is no mechanism to catch up to up to date version number in eventual no-read repair, it does not guarantee consistency.

*This assumes passwordless SSH between all VMs has been set up.*

*Make sure the SSH key for your system is present in Github and the repository is cloned and up to date on all VMs. Also the correct NetID should be entered in all necessary scripts and test files*

*As permitted in the specifications, we have fixed the introducer to be VM=1*

## How to Run Distributed Key-Value Store

```console
cd ~/fa26_cs425_.group-mp_.team-61/mp3

bash ./scripts/deploy_mp.sh <net-id> 0 1 #This will initialize distributed group membership with all the known VMs. If only wanting to add one at a time (must start with introducer), run: bash ./scripts/deploy_mp.sh <net-id> <vm-number> 1
```

*demo.sh has the most detailed outline of commands and how to run Distributed Key-Value Store

## Command-Line Commands
1. `VM=<vm-number> go run ./cli/run_cmd.go list_mem`: If VM number is not 0, will list the membership list on the VM, otherwise will list the membership list for all VMs in group

2. `VM=<vm-number> go run ./cli/run_cmd.go list_self`: If VM number is not 0, will list the process ID for VM, otherwise will list the process ID for all VMs in group

3. `VM=<vm-number> go run ./cli/run_cmd.go display_suspects`: If VM number is not 0, will list all processes VM ever suspected along with the time at which VM suspected the process (since Pi launched), otherwise will list all processes each VM ever suspected along with the time at which each VM suspected the process (since Pi launched) for all VMs in group. 

4. `VM=<vm-number> go run ./cli/run_cmd.go display_protocol`: If VM number is not 0, show whether suspicion is enabled or disabled for VM, otherwise will show whether suspicion is enabled or disabled for all VMs

5. `VM=0 go run ./cli/run_cmd.go "set_drop_rate <perecent>"`: artificially simulate a specific message drop rate

6. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "put <key> <localfilename>"`: Creates or updates key with bytes (all the content) from localfilename, which refers to the file on the local file system at the client. Prints status, ID of the key in the ring, and the acknowledging nodes.

7. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "get <key> <localfilename>"`: Fetches the value of the key and write it to a local file. Prints status and returned version to the terminal. If the key is not in DKVS, returns NOT_FOUND status.

8. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "ls <key>"`: Lists all machine (VM) addresses (along with the VMs’ IDs on the ring)
where this key should be is currently stored. Also prints the ID of the key on the ring.

9. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "liststore"`: Lists the set of key names (along with their keyIDs) that are replicated (stored) on DKVS at this process/VM. Also, prints the process/VM’s ID on the ring.

10. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "getfromreplica <VMaddress> <key> <localfilename>"`: Fetches only that replica's local value for the key, and store it locally on localfilename, but do not perform any further actions, such as read repair. Print status and returned version to the terminal. If the key does not exist on the replica, returns NOT_FOUND status.

11. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "list_mem_ids"`: Augments list_mem from MP2 to also print the ID on the ring that each node in the membership list maps to.

12. `USER=<net-id> VM=<coordinator-vm-number> go run ./cli/run_cmd.go "multiput <key> <#bytes> <VMi> <VMj> ..."`: Launches puts from VMi,…VMj simultaneously to the same key; each VM can choose an arbitrary local file with the specified number of random bytes as the value for its put.

13. `VM=0 go run ./cli/run_cmd.go "consistency_mode <strong, eventual-noRR, eventual-RR>"`: Switches between the aforementioned 3 modes.

14. `VM=0 go run ./cli/run_cmd.go "display_consistency_mode"`: If VM number is not 0, shows consistency mode for VM, otherwise will show consistency mode for all VMs

----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

15. `kill_mp.sh <net-id> <vm-number> <reset>`: If VM number is specified, will kill the server on the VM, otherwise kills servers on all VMs (Simulates Failure). Reset 1 clears persistent files, 0 doesn't.

16. `run_mp.sh <net-id> <vm-number> <reset>`: If VM number is specified, will start the server on the VM, otherwise starts servers on all VMs (Simulates Joining The Group). Reset 1 clears persistent files, 0 doesn't.

17. `deploy_mp.sh <net-id> <vm-number> <reset>`: If VM number is specified, will kill any existing servers on the VM and starts a new server, otherwise, kills and starts servers on all VMs. Reset 1 clears persistent files, 0 doesn't.

