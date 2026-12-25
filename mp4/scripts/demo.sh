#!/bin/bash

# Before you come in, set up DKVS and RainStorm on 10 VMs, ready to start Test 1. All MP3 commands must work, and passwordless SSH access to all VMs must be set up so that the TA can run a command directly on any VM. Configure MP3 to store 3 copies of each key (i.e., N=3) with R=2 and W=2.

cd ~/fa26_cs425_.group-mp_.team-61/mp4
bash ./scripts/dkvs/deploy_dkvs.sh srv7 0 1 

# Rainstorm will be invoked as follows:

# RainStorm <Nstages> 3 <op1_exe> <op1_args> ... <opNstages_exe> <opNstages_args> <input_src_file> <DKVS_dest_file> <exactly_once:true|false> <autoscale_enabled:true|false> <INPUT_RATE> <LW> <HW>


# Test 1 (Correctness and Performance of RainStorm without failures) [15%]:  

# Run Application 1 on Dataset 1.

# Exactly-once enabled

# INPUT_RATE = 100 tuples/sec

bash ./scripts/rainstorm/deploy_rainstorm.sh srv7 0 2 3 app1_stage1 "___" app1_stage2 "___ stateful" dataset1.csv ___ true false 100

# Check 1 - Continuous outputs: The outputs should be produced continuously. We will check for continuous output by:

# monitoring the tasks' local audit trail files.

# less +F ./src/rainstorm/machine.<run>.<start_time_task>.<vm>.<task_num>.log

# monitoring the final stage's console output. 

# Check 2 - Correctness: TAs will ask you to generate the output file with final_stage_output and show it, the line count, and the grep for the occurrence of one/more keywords in the results. 

VM=1 PORT=4249 ./cli/mp4-cli "final_stage_output ___"
less ./cli/data/___
grep "" ./cli/data/___


#         4. Check 3 - Performance: time to process the entire dataset should be within 30 ± error seconds.

# Test 2 (Exactly-once under failures) [15%]: 

# Run Application 1 on Dataset 1.

# Exactly-once enabled

# INPUT_RATE = 100 tuples/sec

bash ./scripts/rainstorm/deploy_rainstorm.sh srv7 0 2 3 app1_stage1 "___" app1_stage2 "___ stateful" dataset1.csv ___ true false 100

# After around 10 seconds, kill a RainStorm task process while the application is in the middle of streaming outputs. TA will pick the task using list_tasks. The Source task and stateful tasks will not be killed.

VM=1 PORT=4249 ./cli/mp4-cli "list_tasks"
bash ./scripts/rainstorm/kill_task.sh srv7 ___ ___

# Don’t run at more than 100 tuples/sec; else, it will be challenging to perform this test.

# RainStorm should restart the failed task, which should resume its work in that stage.

# TAs will check that:

# Results of the failure-free run and the failure run are identical. We will use sort and diff.

diff <(sort ___) <(sort ___)

# There are no duplicates in the output. We will use sort|uniq -c to verify this.

sort|uniq -c ___

# We will ask to see the audit trail on the leader and the new task.<

# less +F ./src/rainstorm/machine.<run>.<start_time_task>.<vm>.-1.log

# Test 3 (autoscaling under no failures) [10%]:  

# Run Application 2 on Dataset 2.

# Autoscaling enabled 

# TA will provide INPUT_RATE, LW, and HW during demo

bash ./scripts/rainstorm/deploy_rainstorm.sh srv7 0 2 3 app2_stage1 "___" app2_stage2 "___" dataset2.csv ___ false true ___ ___ ___

# Autoscaling decisions should be made within a maximum of 3 seconds from when a tuple rate threshold is breached. 

# Autoscaling should scale up/down one task at a time, per the spec. Your implementation should wait for an in-progress scaling event to complete before sampling again & deciding whether further scaling is required.

# Changes in the pattern frequency will result in a higher data rate than your HW or a lower data rate than your LW.  

# TAs will check for adjustments in the task count for stage 2 by looking at the audit trails of the leader and the new tasks and by invoking list_tasks.

# TAs will ask you to generate the output file with final_stage_output and show it, and grep for the occurrence of one/more keywords in the results and check that each tuple is output at least once.

# Test 4 (Interview) [20%]:
# (15 minutes)

# The TAs will ask you to walk through portions of your design in detail.  Please prepare to justify your design choices and explain your code.  

# We will ask various in-depth questions about the design and code to individual team members.

# We will check that you have not hardcoded the transformations but have, in fact, implemented MP4 as a generic system. If we find you have hardcoded your system, or generated code you cannot explain, you may lose more than the points allotted to Test 4.

# Describe to the TAs how you split work during the MP4 design & implementation. Don’t take too long: just 10 seconds or so to describe.

