# CS 425 (fa26) repo for .group-mp_.team-61

- NetID: amey2, GitHub username: [@amey-gupt](https://github.com/amey-gupt), Name: Amey Gupta
- NetID: srv7, GitHub username: [@vsmart-06](https://github.com/vsmart-06), Name: Srivishnu Vusirikala

## Description / Design

We designed a highly efficient Rainstorm Stream Processing System.

*This assumes passwordless SSH between all VMs has been set up.*

*Make sure the SSH key for your system is present in Github and the repository is cloned and up to date on all VMs. Also the correct NetID should be entered in all necessary scripts and test files*

*As permitted in the specifications, we have fixed the introducer and leader to be VM=1*

## How to Run Rainstorm Stream Processing System

```console
cd ~/fa26_cs425_.group-mp_.team-61/mp4

bash ./scripts/deploy_mp.sh <net_id> <vm_number> <reset> <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> … <opNstages_exe> <opNstages_args> <input_src_file> <DKVS_dest_file> <exactly_once:true|false> <autoscale_enabled:true|false> <INPUT_RATE> <LW> <HW>
# This (re)starts the Distributed Key-Value Store on the VMs and launches a RainStorm run from the leader (VM 1).
```

*`scripts/demo.sh` has the most detailed outline of commands and how to run RainStorm.*

## Command-Line Commands

All CLI commands are run from `mp4/`. `VM=0` sends the command to every VM; any other number sends it to that VM only.

- **Port 4250 (default):** commands go to the DKVS node processes (items 1–14).
- **Port 4249 (`PORT=4249`):** commands go to the RainStorm leader on VM 1 (items 15–17).

Files written by `get`, `getfromreplica`, `final_stage_output` and `dump_log` are saved in `mp4/cli/data/`.

### DKVS / membership commands (port 4250)

1. `VM=<vm-number> go run ./cli/run_cmd.go list_mem`: If VM number is not 0, will list the membership list on the VM, otherwise will list the membership list for all VMs in group

2. `VM=<vm-number> go run ./cli/run_cmd.go list_self`: If VM number is not 0, will list the process ID for VM, otherwise will list the process ID for all VMs in group

3. `VM=<vm-number> go run ./cli/run_cmd.go display_suspects`: If VM number is not 0, will list all processes VM ever suspected along with the time at which VM suspected the process (since Pi launched), otherwise will list all processes each VM ever suspected along with the time at which each VM suspected the process (since Pi launched) for all VMs in group. 

4. `VM=<vm-number> go run ./cli/run_cmd.go display_protocol`: If VM number is not 0, show whether suspicion is enabled or disabled for VM, otherwise will show whether suspicion is enabled or disabled for all VMs

5. `VM=0 go run ./cli/run_cmd.go "set_drop_rate <percent>"`: artificially simulate a specific message drop rate

6. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "put <key> <localfilename>"`: Creates or updates key with bytes (all the content) from localfilename, which refers to the file on the local file system at the client. Prints status, ID of the key in the ring, and the acknowledging nodes.

7. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "get <key> <localfilename>"`: Fetches the value of the key and write it to a local file. Prints status and returned version to the terminal. If the key is not in DKVS, returns NOT_FOUND status.

8. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "ls <key>"`: Lists all machine (VM) addresses (along with the VMs’ IDs on the ring)
where this key should be is currently stored. Also prints the ID of the key on the ring.

9. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "liststore"`: Lists the set of key names (along with their keyIDs) that are replicated (stored) on DKVS at this process/VM. Also, prints the process/VM’s ID on the ring.

10. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "getfromreplica <VMaddress> <key> <localfilename>"`: Fetches only that replica's local value for the key, and store it locally on localfilename, but do not perform any further actions, such as read repair. Print status and returned version to the terminal. If the key does not exist on the replica, returns NOT_FOUND status.

11. `VM=<coordinator-vm-number> go run ./cli/run_cmd.go "list_mem_ids"`: Augments list_mem from MP2 to also print the ID on the ring that each node in the membership list maps to.

12. `USER=<net-id> VM=<coordinator-vm-number> go run ./cli/run_cmd.go "multiput <key> <#bytes> <VMi> <VMj> ..."`: Launches puts from VMi,…VMj simultaneously to the same key; each VM can choose an arbitrary local file with the specified number of random bytes as the value for its put.

13. `VM=0 go run ./cli/run_cmd.go "consistency_mode <strong, eventual-noRR, eventual-RR>"`: Switches between the aforementioned 3 modes.

14. `VM=<vm-number> go run ./cli/run_cmd.go "display_consistency_mode"`: If VM number is not 0, shows consistency mode for VM, otherwise will show consistency mode for all VMs

### RainStorm commands (port 4249)

15. `VM=1 PORT=4249 go run ./cli/run_cmd.go "list_tasks"`: Lists all the tasks running on the Rainstorm application

16. `VM=1 PORT=4249 go run ./cli/run_cmd.go "final_stage_output <dest_file>"`: Stitches together the destination file outputs from the DKVS

17. `VM=1 PORT=4249 go run ./cli/run_cmd.go "dump_log <vm> <pid> <filename>"`: Writes the audit file to the local filename

### Scripts

Run from `mp4/`. A VM number of 0 means all VMs.

18. `bash ./scripts/rainstorm/kill_rainstorm.sh <net-id> <vm-number>`: Terminates the Rainstorm application without shutting down the DKVS. On VM 0 or 1 it first sends `terminate_run` to the leader.

19. `bash ./scripts/rainstorm/kill_task.sh <net-id> <vm-number> <pid>`: Kills a Rainstorm task with the specified PID on the specified VM

20. `bash ./scripts/kill_mp.sh <net-id> <vm-number> <reset>`: If VM number is specified, will kill the server on the VM, otherwise kills servers on all VMs (Simulates Failure). Reset 1 clears persistent files, 0 doesn't.

21. `bash ./scripts/deploy_mp.sh <net_id> <vm_number> <reset> <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> … <opNstages_exe> <opNstages_args> <input_src_file> <DKVS_dest_file> <exactly_once:true|false> <autoscale_enabled:true|false> <INPUT_RATE> <LW> <HW>`: Redeploys the DKVS on the VM (or all VMs if VM number is 0) with `deploy_dkvs.sh`, then starts a new RainStorm run with the remaining arguments using `deploy_rainstorm.sh`. Reset 1 clears persistent files, 0 doesn't.

22. `bash ./scripts/dkvs/deploy_dkvs.sh <net-id> <vm-number> <reset>`: Kills and restarts the DKVS node on the VM (or all VMs). Reset 1 clears persistent files, 0 doesn't.

23. `bash ./scripts/dkvs/run_dkvs.sh <net-id> <vm-number> <reset>`: Starts the DKVS node on the VM (or all VMs). VM 1 starts as the introducer.

24. `bash ./scripts/dkvs/kill_dkvs.sh <net-id> <vm-number> <reset>`: Kills the DKVS node on the VM (or all VMs).

25. `bash ./scripts/rainstorm/deploy_rainstorm.sh <net-id> <vm-number> <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> … <opNstages_exe> <opNstages_args> <input_src_file> <DKVS_dest_file> <exactly_once:true|false> <autoscale_enabled:true|false> <INPUT_RATE> <LW> <HW>`: Kills any running RainStorm processes, then starts a new run from the leader on VM 1. The DKVS must already be running.

26. `bash ./scripts/rainstorm/run_rainstorm.sh <net-id> <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> … <opNstages_exe> <opNstages_args> <input_src_file> <DKVS_dest_file> <exactly_once:true|false> <autoscale_enabled:true|false> <INPUT_RATE> <LW> <HW>`: Starts the RainStorm leader on VM 1 with the given run arguments, without killing anything first.

## Spark (for the RainStorm comparison)

Run from VM1, inside `mp4/`:

```bash
bash scripts/spark/spark_cluster.sh <netid> install   # sets up all 10 VMs over SSH; safe to re-run
bash scripts/spark/spark_cluster.sh <netid> start
bash scripts/spark/spark_cluster.sh <netid> status    # expect 10 workers, 10 DataNodes
```

Run a job (same arguments as RainStorm; output goes to HDFS):

```bash
~/spark/bin/spark-submit scripts/spark/spark_job.py <Nstages> <Mtasks_per_stage> \
    <op1_exe> <op1_args> ... <opN_exe> <opN_args> \
    <input_src_file> <dest_dir> \
    <exactly_once:true|false> <autoscale_enabled:true|false> \
    <INPUT_RATE> [<LW> <HW>]
```

Example: one identity stage with 4 tasks, at 250 lines/sec (`""` = no operator args):

```bash
~/spark/bin/spark-submit scripts/spark/spark_job.py 1 4 operators/executables/identity "" \
    data/dataset2.csv /out/test true false 250
~/hadoop/bin/hdfs dfs -cat '/out/test/batch=*/part-*'
```

Stop the cluster:

```bash
bash scripts/spark/spark_cluster.sh <netid> stop
```

UIs: Spark `http://fa26-cs425-6101.cs.illinois.edu:8080`, HDFS `http://fa26-cs425-6101.cs.illinois.edu:9870`.

## Datasets

- `ghcn_daily_1900.csv` (152 MB, 4.7M rows): NOAA GHCN-Daily weather observations for 1900, one row per station/day/element (e.g. `TMAX`). [Source](https://noaa-ghcn-pds.s3.amazonaws.com/csv/by_year/1900.csv)
- `jhu_covid19_cases.csv` (193 MB, 951K rows): JHU COVID-19 confirmed/death counts by region and date. [Source](https://covid19-lake.s3.amazonaws.com/tableau-jhu/csv/COVID-19-Cases.csv)
