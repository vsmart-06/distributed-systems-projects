package main

import (
	"fmt"
	"net/rpc"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const VMS int = 10
const POLL_TIMEOUT_NS = 500 * time.Millisecond

var NUM_STAGES int
var NUM_TASKS int
var SOURCE string
var DEST string
var ONCE bool = false
var AUTOSCALE bool = false
var INPUT_RATE int
var LW int = 0
var HW int = 0
var stage_mapping []RainstormStage
var stage_mutex sync.Mutex

var leader_task TaskInfo

type ExecutableArgs struct {
	Executable string
	Args       []string
}

type TaskInfo struct {
	Node    NodeId
	VM      int
	PID     int
	Created int64
}

type RainstormStage struct {
	Tasks    []TaskInfo
	Args     ExecutableArgs
	Stateful bool
}

func (s RainstormStage) Nodes() []NodeId {
	nodes := make([]NodeId, len(s.Tasks))
	for i, t := range s.Tasks {
		nodes[i] = t.Node
	}
	return nodes
}

type StartAck struct {
	Index   int
	Success bool
}

var task_mutex sync.Mutex
var task_cnt int = 1

var dest_tasks_mutex sync.Mutex
var dest_tasks []int

type ProcessKey struct {
	VM  int
	PID int
}

var poll_mutex sync.Mutex
var client_connections map[TaskInfo]*rpc.Client = make(map[TaskInfo]*rpc.Client)

var pid_history_mutex sync.Mutex
var pid_history map[ProcessKey]int = make(map[ProcessKey]int)

func RunTask(exec_args ExecutableArgs, next_stage []NodeId, stage int, task int, source bool, task_id int, restart bool) (bool, TaskInfo) {
	LogCommand(fmt.Sprintf("Started stage %d task %d startup", stage, task), false)
	defer LogCommand(fmt.Sprintf("Finished stage %d task %d startup", stage, task), false)

	home, _ := os.UserHomeDir()
	start_task := home + REPO_ROOT + "/scripts/rainstorm/run_task.sh"

	vm_pos := 1 + (task_id % VMS)

	created := time.Now().UnixMilli()

	cmd := fmt.Sprintf("bash %s %s %d %d %d %d", start_task, USER, vm_pos, task_id, RUN, created)
	go_cmd := exec.Command("bash", "-c", cmd)

	_, err := go_cmd.Output()
	if err != nil {
		LogCommand(fmt.Sprintf("Failed to allocate stage %d task %d in VM %d: %s", stage, task, vm_pos, err.Error()), false)
		return false, TaskInfo{}
	}

	node := NodeId{fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", vm_pos), PORT + task_id, 0}

	var client *rpc.Client

	for try := 0; try < 50; try++ {
		client, err = rpc.DialHTTP("tcp", node.IP+":"+strconv.Itoa(node.Port))
		if err != nil {

			time.Sleep(100 * time.Millisecond)

			continue
		}

		break
	}

	if err != nil {
		LogCommand(fmt.Sprintf("Dialing: Failed to allocate stage %d task %d in VM %d: %s", stage, task, vm_pos, err.Error()), false)
		return false, TaskInfo{}
	}

	defer client.Close()

	var reply int

	if source {
		err = client.Call("Task.StartSource", StartArgs{exec_args, next_stage, SOURCE, int64(INPUT_RATE), ONCE}, &reply)
		if err != nil {
			LogCommand(fmt.Sprintf("RPC: Failed to allocate source in VM %d: %s", vm_pos, err.Error()), false)
			return false, TaskInfo{}
		}
	} else {
		file := ""
		if stage == NUM_STAGES {
			file = DEST
		}

		err = client.Call("Task.StartOperator", StartArgs{exec_args, next_stage, file, 0, ONCE}, &reply)
		if err != nil {
			LogCommand(fmt.Sprintf("RPC: Failed to allocate stage %d task %d in VM %d: %s", stage, task, vm_pos, err.Error()), false)
			return false, TaskInfo{}
		}

		if stage == NUM_STAGES && !restart {
			dest_tasks_mutex.Lock()
			dest_tasks = append(dest_tasks, task_id)
			dest_tasks_mutex.Unlock()

			LogCommand(fmt.Sprintf("Recorded task %d as a destination task for %s", task_id, DEST), false)
		}
	}

	pid_history_mutex.Lock()
	pid_history[ProcessKey{vm_pos, reply}] = task_id
	pid_history_mutex.Unlock()

	start_event := "Task start"
	if restart {
		start_event = "Task restart"
	}

	LogCommand(fmt.Sprintf("%s: stage %d task %d, VM %s, PID %d, op_exe %s, audit file %s", start_event, stage, task, node.IP, reply, exec_args.Executable, AuditFile(RUN, created, vm_pos, task_id)), false)

	return true, TaskInfo{node, vm_pos, reply, created}
}

func AllocateTasks(operators []string) {
	LogCommand("Begin allocating tasks", false)
	defer LogCommand("Finished allocating tasks", false)

	stage_mutex.Lock()
	stage_mapping = make([]RainstormStage, NUM_STAGES+1)
	stage_mutex.Unlock()

	LogCommand(fmt.Sprintf("Run ID %d", RUN), false)

	LogCommand(fmt.Sprintf("Stages %d, tasks %d", NUM_STAGES, NUM_TASKS), false)

	var next_stage []NodeId
	for i := NUM_STAGES - 1; i >= 0; i-- {
		stage := i + 1

		current_stage := make([]TaskInfo, NUM_TASKS)

		op_args := strings.Split(operators[2*i+1], " ")
		stateful := len(op_args) > 1 && op_args[len(op_args)-1] == "stateful"
		if stateful {
			op_args = op_args[:len(op_args)-1]
		}

		exec_args := ExecutableArgs{operators[2*i], op_args}

		todo := make(chan int, NUM_TASKS)
		for j := 1; j <= NUM_TASKS; j++ {
			todo <- j
		}

		acks := make(chan StartAck, NUM_TASKS)

		done := 0
		for done < NUM_TASKS {
			for range NUM_TASKS - done {
				j := <-todo

				cur_task := task_cnt
				task_cnt++

				go func(idx int) {
					success, info := RunTask(exec_args, next_stage, stage, idx, false, cur_task, false)

					if !success {
						acks <- StartAck{idx, false}
						return
					}

					current_stage[idx-1] = info
					LogCommand(fmt.Sprintf("Allocated stage %d task %d in VM %d", stage, idx, info.VM), false)

					acks <- StartAck{idx, true}
				}(j)
			}

			for range NUM_TASKS - done {
				read := <-acks

				if read.Success {
					done++
				} else {
					todo <- read.Index
				}
			}
		}

		stage_mutex.Lock()
		stage_mapping[stage] = RainstormStage{current_stage, exec_args, stateful}
		next_stage = stage_mapping[stage].Nodes()
		stage_mutex.Unlock()
	}

	source_args := ExecutableArgs{"source", []string{SOURCE}}
	success, info := RunTask(source_args, next_stage, 0, 1, true, task_cnt, false)
	task_cnt++
	if !success {
		LogCommand("Failed to allocate source task", false)
		return
	}

	stage_mutex.Lock()
	stage_mapping[0] = RainstormStage{[]TaskInfo{info}, source_args, false}
	stage_mutex.Unlock()

	go PollRate()
}

func FinalStageOutput(dest string) (string, []byte, error) {
	dest_tasks_mutex.Lock()
	tasks := slices.Clone(dest_tasks)
	dest_tasks_mutex.Unlock()

	slices.Sort(tasks)
	tasks = slices.Compact(tasks)

	if len(tasks) == 0 {
		return "", nil, fmt.Errorf("No final-stage tasks recorded for this run")
	}

	LogCommand(fmt.Sprintf("Stitching DKVS output for %s from tasks %v", dest, tasks), false)

	var output []byte
	report := ""
	batches := 0
	lines := 0

	for _, task := range tasks {
		task_batches, err := ReadTrain(fmt.Sprintf("%s-%d", dest, task))
		if err != nil {
			return "", nil, err
		}

		for _, batch := range task_batches {
			for _, line := range strings.SplitAfter(string(batch), "\n") {
				if line == "" {
					continue
				}

				_, tuple, _ := strings.Cut(line, "\t")
				output = append(output, tuple...)
				lines++
			}
		}

		batches += len(task_batches)
		report += fmt.Sprintf("\ntask %d: %d batches", task, len(task_batches))
	}

	to_return := fmt.Sprintf("Stitched %d batches (%d lines, %d bytes) for %s:%s", batches, lines, len(output), dest, report)
	LogCommand(to_return, false)

	return to_return, output, nil
}

func DumpLog(vm int, pid int) (string, []byte, error) {
	pid_history_mutex.Lock()
	task_id, ok := pid_history[ProcessKey{vm, pid}]
	pid_history_mutex.Unlock()

	if !ok {
		return "", nil, fmt.Errorf("No task with PID %d recorded on VM %d", pid, vm)
	}

	dest_tasks_mutex.Lock()
	dest := slices.Contains(dest_tasks, task_id)
	dest_tasks_mutex.Unlock()

	prefix := fmt.Sprintf("log-%d-%d", RUN, task_id)
	if dest {
		prefix = fmt.Sprintf("%s-%d", DEST, task_id)
	}

	batches, err := ReadTrain(prefix)
	if err != nil {
		return "", nil, err
	}

	if len(batches) == 0 {
		return "", nil, fmt.Errorf("No log entries in DKVS for task %d (%s)", task_id, prefix)
	}

	log := slices.Concat(batches...)

	to_return := fmt.Sprintf("dump_log complete: task %d (VM %d, PID %d), %d batches (%d bytes) from %s", task_id, vm, pid, len(batches), len(log), prefix)
	LogCommand(to_return, false)

	return to_return, log, nil
}

func (f *Node) ReportDuplicate(report DuplicateReport, reply *bool) error {
	LogCommand(fmt.Sprintf("Rejected duplicate tuple %s at VM %d task %d", report.Id, report.VM, report.Task), false)
	*reply = true
	return nil
}

func RestartTask(node NodeId) {
	task_id := node.Port - PORT
	if task_id < 1 {
		return
	}

	LogCommand(fmt.Sprintf("Detected failed task %d on VM %s", task_id, node.IP), false)

	stage_mutex.Lock()
	stage := -1
	slot := -1
	for i := 0; i <= NUM_STAGES && stage == -1; i++ {
		for j, t := range stage_mapping[i].Tasks {
			if t.Node.Port == node.Port {
				stage = i
				slot = j
				break
			}
		}
	}

	if stage == 0 {
		stage_mutex.Unlock()
		LogCommand("Source task failed, not restarting", false)
		return
	}

	if stage == -1 {
		stage_mutex.Unlock()
		LogCommand(fmt.Sprintf("Task %d not found in stage mapping, not restarting", task_id), false)
		return
	}

	exec_args := stage_mapping[stage].Args
	var next_stage []NodeId
	if stage < NUM_STAGES {
		next_stage = stage_mapping[stage+1].Nodes()
	}
	stage_mutex.Unlock()

	success, info := RunTask(exec_args, next_stage, stage, slot+1, false, task_id, true)
	if !success {
		LogCommand(fmt.Sprintf("Failed to restart task %d", task_id), false)
		return
	}

	stage_mutex.Lock()
	stage_mapping[stage].Tasks[slot] = info
	stage_mutex.Unlock()

	LogCommand(fmt.Sprintf("Restarted task %d in stage %d on VM %s with PID %d", task_id, stage, info.Node.IP, info.PID), false)
}

func PollRate() {
	skip_scaling := false

	for {
		time.Sleep(time.Second)
		scaled := false

		stage_mutex.Lock()
		mapping_copy := stage_mapping
		stage_mutex.Unlock()

		for i, stage := range mapping_copy {
			stage_chan := make(chan float64, len(stage.Tasks))
			var stage_rate float64 = 0

			for _, task := range stage.Tasks {
				go func() {
					var err error

					poll_mutex.Lock()
					client, ok := client_connections[task]
					poll_mutex.Unlock()

					if !ok {
						client, err = rpc.DialHTTP("tcp", task.Node.IP+":"+strconv.Itoa(task.Node.Port))
						if err != nil {
							LogCommand(err.Error(), false)
							stage_chan <- 0
							return
						}

						poll_mutex.Lock()
						client_connections[task] = client
						poll_mutex.Unlock()
					}

					var rate float64
					err = client.Call("Task.PollRate", true, &rate)
					if err != nil {
						LogCommand(err.Error(), false)
						poll_mutex.Lock()
						delete(client_connections, task)
						poll_mutex.Unlock()
						client.Close()
						stage_chan <- 0
						return
					}

					LogCommand(fmt.Sprintf("Rate of task %d in stage %d: %.2f tuples/s", task.Node.Port-PORT, i, rate), false)
					stage_chan <- rate
				}()
			}

			timeout := time.After(POLL_TIMEOUT_NS)
		collect:
			for range stage.Tasks {
				select {
				case rate := <-stage_chan:
					stage_rate += rate
				case <-timeout:
					LogCommand(fmt.Sprintf("Timed out polling rates in stage %d", i), false)
					break collect
				}
			}

			stage_rate /= float64(len(stage.Tasks))

			if i == 0 {
				if stage_rate > 0 && stage_rate < 0.9*float64(INPUT_RATE) {
					LogCommand("Source is streaming tuples too slowly", false)
				}
				continue
			}

			if !AUTOSCALE || stage.Stateful || skip_scaling || scaled {
				continue
			}

			if stage_rate > float64(HW) {
				LogCommand(fmt.Sprintf("Upscaling stage %d: rate %.2f tuples/s per task above HW %d", i, stage_rate, HW), false)
				scaled = true

				next := []NodeId{}
				if i < len(mapping_copy)-1 {
					next = mapping_copy[i+1].Nodes()
				}

				var task TaskInfo
				var ok bool
				for {
					task_mutex.Lock()
					ok, task = RunTask(stage.Args, next, i, len(stage.Tasks)+1, false, task_cnt, false)
					task_cnt++
					task_mutex.Unlock()

					if ok {
						break
					}
				}

				stage_mutex.Lock()
				stage_mapping[i].Tasks = append(stage_mapping[i].Tasks, task)
				stage_mutex.Unlock()

				ModifyUpstream(i)

				LogCommand(fmt.Sprintf("Upscaled stage %d: started task %d on VM %d, PID %d, now %d tasks", i, task.Node.Port-PORT, task.VM, task.PID, len(stage.Tasks)+1), false)
			} else if stage_rate < float64(LW) && len(stage.Tasks) > 1 {
				LogCommand(fmt.Sprintf("Downscaling stage %d: rate %.2f tuples/s per task below LW %d", i, stage_rate, LW), false)
				scaled = true

				task := stage.Tasks[len(stage.Tasks)-1]

				stage_mutex.Lock()
				stage_mapping[i].Tasks = stage_mapping[i].Tasks[:len(stage_mapping[i].Tasks)-1]
				stage_mutex.Unlock()

				ModifyUpstream(i)

				home, _ := os.UserHomeDir()
				kill_task := home + REPO_ROOT + "/scripts/rainstorm/kill_task.sh"

				cmd := fmt.Sprintf("bash %s %s %d %d", kill_task, USER, task.VM, task.PID)
				go_cmd := exec.Command("bash", "-c", cmd)

				go_cmd.Output()

				poll_mutex.Lock()
				conn, ok := client_connections[task]
				if ok {
					err := conn.Close()
					delete(client_connections, task)
					if err != nil {
						LogCommand(err.Error(), false)
					}
				}
				poll_mutex.Unlock()

				LogCommand(fmt.Sprintf("Downscaled stage %d: stopped task %d on VM %d, PID %d, now %d tasks", i, task.Node.Port-PORT, task.VM, task.PID, len(stage.Tasks)-1), false)
			}
		}

		skip_scaling = scaled
	}
}

func ModifyUpstream(stage int) {
	stage_mutex.Lock()
	upstream := slices.Clone(stage_mapping[stage-1].Tasks)
	next := stage_mapping[stage].Nodes()
	stage_mutex.Unlock()

	for _, task := range upstream {
		var err error

		poll_mutex.Lock()
		client, ok := client_connections[task]
		poll_mutex.Unlock()

		if !ok {
			client, err = rpc.DialHTTP("tcp", task.Node.IP+":"+strconv.Itoa(task.Node.Port))
			if err != nil {
				LogCommand(fmt.Sprintf("Failed to update next tasks of task %d: %s", task.Node.Port-PORT, err.Error()), false)
				continue
			}

			poll_mutex.Lock()
			client_connections[task] = client
			poll_mutex.Unlock()
		}

		var reply string
		err = client.Call("Task.ModifyNext", next, &reply)
		if err != nil {
			LogCommand(fmt.Sprintf("Failed to update next tasks of task %d: %s", task.Node.Port-PORT, err.Error()), false)
			poll_mutex.Lock()
			delete(client_connections, task)
			poll_mutex.Unlock()
			client.Close()
		}
	}
}
