# #--------------------------------------------------------------------------------------
# # LIVE DEMO 
# #--------------------------------------------------------------------------------------

# # Start with all nodes in Strong mode.

# bash ./scripts/deploy_mp.sh srv7 0 1

# cd ../mp1 && bash ./scripts/deploy_mp.sh srv7 0 1 # separate terminal

# VM=0 ./cli/run_cmd "consistency_mode strong"

# # Test 1 (Put + Get + correct replicas on ring) [15%]:

# # Put [5%]: Put 5 keys one after the other (key names and input files picked by the TA from the above dataset) using the put command.
# # Put from any VM of your choice.

# VM=1 ./cli/run_cmd "put ___ ___"
# VM=1 ./cli/run_cmd "put ___ ___"
# VM=1 ./cli/run_cmd "put ___ ___"
# VM=1 ./cli/run_cmd "put ___ ___"
# VM=1 ./cli/run_cmd "put ___ ___"

# # After puts are acknowledged
# # Check1: Get [5%]
# # TA randomly picks one key from the ones inserted above and the reader VM. Reader VM should be different from writer VM.
# # Get that key to the local file on that reader VM (use the get command)

# VM=3 ./cli/run_cmd "get ___ temp.txt"

# # Display the fetched file using more/less/tail. Use diff between the fetched copy and the local dataset copy (from the dataset stored locally) and show they are identical.

# tail -20 ./cli/data/temp.txt
# diff ./cli/data/___ ./cli/data/temp.txt

# # Check2: Correct replicas on the ring [5%]
# # For the same key, show that the picked key is replicated on the first n successors of keyID on the ring. Use “ls key” command to get keyID and replicas. And use “list_mem_ids” to print the sorted membership list of VM IDs on the ring.

# VM=1 ./cli/run_cmd "ls ___"
# VM=1 ./cli/run_cmd "list_mem_ids"

# # Check logs on VMs that they actually processed these requests.

# # Use dgrep from mp1 (already running)

# # Check that the key is replicated on the first n nodes with IDs>=keyid (wraps around the ring). Use “liststore” command on one randomly picked VM (TA picks VM) to show that the picked VM stores that key.

# VM=___ ./cli/run_cmd "liststore"
# VM=___ ./cli/run_cmd "liststore"
# VM=___ ./cli/run_cmd "liststore"
# VM=___ ./cli/run_cmd "liststore"
# VM=___ ./cli/run_cmd "liststore"

# # Test 2 (Failures + Strong Consistency) [20%]: Continue with the strong mode.

# # For the key picked in checks 1 and 2 above, crash two random replicas of the key (kill -9). We may pick the coordinator, so you cannot assume the coordinator doesn’t fail. Fail without leaving the group/deleting the node from the membership list and without reassigning keys (see the MP spec).

# bash ./scripts/kill_mp.sh srv7 ___ 0
# bash ./scripts/kill_mp.sh srv7 ___ 0

# # Perform a put with the input filename picked by TA

# VM=1 ./cli/run_cmd "put ___ ___"

# # Put succeeds with 2 failed nodes [5%]
# # Bring the processes up on the two nodes we killed, and then crash two of the remaining three replicas.

# bash ./scripts/run_mp.sh srv7 ___ 0
# bash ./scripts/run_mp.sh srv7 ___ 0

# bash ./scripts/kill_mp.sh srv7 ___ 0
# bash ./scripts/kill_mp.sh srv7 ___ 0

# # Pre-check: GetFromReplica from 2 restarted VMs [5%]
# # Use getfromreplica to inspect the key’s local value and version on each of the two restarted replicas.
# # Verify that both replicas restarted with their existing on-disk data and are marked up with their original ring identities.

# VM=1 ./cli/run_cmd "getfromreplica ___ ___ ___"
# VM=1 ./cli/run_cmd "getfromreplica ___ ___ ___"

# # Check1: Get [5%]
# # TA randomly picks the reader VM.
# # Get that key to the local file on that reader VM (use the get command)

# VM=1 ./cli/run_cmd "get ___ temp.txt"

# # Display the fetched file using more/less/tail. Use diff between the fetched copy and the local dataset copy (from the dataset stored locally) and show they are identical.

# tail -20 ./cli/data/temp.txt
# diff ./cli/data/___ ./cli/data/temp.txt

# # Check2: Getfromreplica from 3 VMs[5%]
# # For the key, call GetFromReplica on VM1, VM2, VM3, where the VMs 1-3 are the three alive replicas of the key.

# VM=1 ./cli/run_cmd "getfromreplica ___ temp1.txt"
# VM=1 ./cli/run_cmd "getfromreplica ___ temp2.txt"
# VM=1 ./cli/run_cmd "getfromreplica ___ temp3.txt"

# # We will check logs on VMs 1-3 to see that they actually processed these requests
# # Diff and show they are identical.

# # maybe use dgrep here to check logs

# diff ./cli/data/temp1.txt ./cli/data/temp2.txt
# diff ./cli/data/temp2.txt ./cli/data/temp3.txt
# diff ./cli/data/temp3.txt ./cli/data/temp1.txt

# #Test 3 (Concurrent PUTs under eventual RR) [25%]:

# # Switch all 10 processes to eventual-RR, with R = 2 and W = 2. Retain membership. For the same key used in Tests 1–2

# VM=0 ./cli/run_cmd "consistency_mode eventual-RR"

# # Failure-free put + get [10%]
# # put(key, localfilename)

# VM=1 ./cli/run_cmd "put ___ ___"

# # After waiting for a while, perform get.

# VM=1 ./cli/run_cmd "get ___ temp.txt"

# # Fail one of the replicas.

# bash ./scripts/kill_mp.sh srv7 ___ 0

# # Concurrent puts [5%]: Use multiput(key, VMi, …, VMj) to launch concurrent puts to this key from at least seven live client VMs. Each client must use a distinct value or, if using the input dataset, a distinct file.

# USER=srv7 VM=1 ./cli/run_cmd "multiput ___ ___ ___ ___ ___ ___ ___ ___"

# # Restart the failed replica with its existing data. Use getfromreplica to inspect the value and version on this recovered replica.

# bash ./scripts/run_mp.sh srv7 ___ 0
# VM=1 ./cli/run_cmd "getfromreplica ___ temp.txt"

# # Issue get for the key. Inspect the returned version and background comparison/read-repair logs.

# VM=1 ./cli/run_cmd "get ___ temp.txt"

# # inspect logs manually (maybe dgrep but unlikely)

# # Check read repair correctness [10%]: After a while, use getfromreplica on all five replicas. Verify that they store the same version and value. Confirm that the fetched files are identical and match one of the input files used in the concurrent puts.

# VM=1 ./cli/run_cmd "getfromreplica ___ temp1.txt"
# VM=1 ./cli/run_cmd "getfromreplica ___ temp2.txt"
# VM=1 ./cli/run_cmd "getfromreplica ___ temp3.txt"
# VM=1 ./cli/run_cmd "getfromreplica ___ temp4.txt"
# VM=1 ./cli/run_cmd "getfromreplica ___ temp5.txt"

# for i in {1..5}; do
#     for j in {1..5}; do
#         if [[ $i -eq $j ]]; then
#             continue
#         fi

#         diff ./cli/data/temp$i.txt ./cli/data/temp$j.txt
#     done
# done

# #--------------------------------------------------------------------------------------
# # PERSONAL TESTING
# #--------------------------------------------------------------------------------------

# # bash ./scripts/kill_mp.sh srv7 1 0
# # bash ./scripts/deploy_mp.sh srv7 0 1
# # bash ./scripts/run_mp.sh srv7 1 0

# # VM=2 ./cli/run_cmd list_mem

# # for i in {1..10}; do
# #     printf -v vm "fa26-cs425-61%02d.cs.illinois.edu" $i
# #     VM=1 ./cli/run_cmd "ls $vm"
# # done

# # VM=1 ./cli/run_cmd "ls fa26-cs425-6101.cs.illinois.edu"

# # VM=1 ./cli/run_cmd "put srv7 local.txt"

# # VM=1 ./cli/run_cmd "ls srv7"

# # VM=3 ./cli/run_cmd "liststore"

# # VM=1 ./cli/run_cmd "get amey2 l1.txt" &
# # VM=1 ./cli/run_cmd "get amey2 l2.txt" &
# # VM=1 ./cli/run_cmd "get amey2 l3.txt" &
# # VM=1 ./cli/run_cmd "get amey2 l4.txt" &
# # VM=1 ./cli/run_cmd "get amey2 l5.txt" &

# # wait

# # for i in {1..5}; do 
# #     for j in {1..5}; do
# #         if [[ $i == $j ]]; then
# #             continue
# #         fi

# #         printf -v f1 "./cli/data/l%d.txt" $i
# #         printf -v f2 "./cli/data/l%d.txt" $j

# #         diff $f1 $f2
# #     done
# # done

# # VM=1 ./cli/run_cmd list_mem_ids

# # VM=1 ./cli/run_cmd "getfromreplica fa26-cs425-6101.cs.illinois.edu srv7 poopoo.txt"

# # bash ./scripts/kill_mp.sh srv7 3 0

# # bash ./scripts/run_mp.sh srv7 3 0

# # VM=1 USER=srv7 ./cli/run_cmd "multiput amey2 1 3 5 6 9"

# # VM=0 ./cli/run_cmd "consistency_mode strong"

# # VM=0 ./cli/run_cmd "display_consistency_mode"

