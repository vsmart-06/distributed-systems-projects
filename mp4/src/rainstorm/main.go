package main

import (
	"fmt"
	"log"
	"maps"
	"math/rand"
	"mp4/shared"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type NodeId struct {
	IP      string
	Port    int
	Version int64
}

type NodeStatus int

const (
	Alive NodeStatus = iota
	Failed
	Left
	Suspect
)

var labels map[NodeStatus]string = map[NodeStatus]string{
	Alive:   "alive",
	Failed:  "failed",
	Left:    "left",
	Suspect: "suspect",
}

var reverse_labels map[string]NodeStatus = map[string]NodeStatus{
	"alive":   Alive,
	"failed":  Failed,
	"left":    Left,
	"suspect": Suspect,
}

type JoinReply struct {
	MemList          map[NodeId]MembershipValue
	Version          int64
	SuspicionEnabled bool
	DropPercent      float64
}

type MembershipValue struct {
	Heartbeat int
	Timestamp int64
	Status    NodeStatus
}

type HeartbeatArgs struct {
	MemList map[NodeId]MembershipValue
	Sender  NodeId
}

type SuspectItem struct {
	Node      NodeId
	Timestamp int64
}

var member_mutex sync.Mutex
var version_mutex sync.Mutex
var suspect_mutex sync.Mutex
var heartbeat_mutex sync.Mutex
var wg sync.WaitGroup

type Node int64
type Introducer int64

var INTRODUCER bool = false
var VM int
var TASK int = 0
var USER string
var RUN int64 = 0
var CREATED int64 = 0

var suspect_list []SuspectItem
var membership_list map[NodeId]MembershipValue
var version_numbers map[NodeId]NodeId
var heartbeat_counter int = 0
var node_id NodeId
var SUSPICION_ENABLED bool = true
var DROP_PERCENT float64 = 0
var start_time int64 = 0

const B int = 3
const HEARTBEAT_INTERVAL_MS int64 = 500
const PORT int = 4250
const FAILURE_INTERVAL_MS int64 = 1500

var SUSPICION_INTERVAL_MS int64 = 1000

const CLEANUP_INTERVAL_MS int64 = 6000

func LogCommand(output string, fatal bool) {
	now := time.Now()

	fmt.Printf("[%s, %d] %s\n", now.Local(), now.UnixMilli()-start_time, output)
	output = fmt.Sprintf("%s Local Time: %d, %s", now.Format(time.RFC3339Nano), now.UnixMilli()-start_time, output)
	if fatal {
		log.Fatalln(output)
	} else {
		log.Println(output)
	}
}

func IsDropped() bool {
	rand_num := rand.Float64()
	return rand_num <= (DROP_PERCENT / 100.0)
}

func (f *Node) ProcessHeartbeat(args HeartbeatArgs, reply *string) error {
	if IsDropped() {
		LogCommand("Message was dropped", false)
		return nil
	}

	now := time.Now().UnixMilli() - start_time

	member_mutex.Lock()

	status, present := membership_list[args.Sender]
	if present && (status.Status == Failed || status.Status == Left) {
		member_mutex.Unlock()
		return nil
	}

	for received_key, received_val := range args.MemList {
		if received_key.IP == node_id.IP {
			heartbeat_mutex.Lock()
			node_id.Version = max(node_id.Version, received_key.Version)
			heartbeat_counter = max(heartbeat_counter, received_val.Heartbeat)
			heartbeat_mutex.Unlock()
		}

		cur_val, ok := membership_list[received_key]

		if !ok && (received_val.Status == Failed || received_val.Status == Left) {
			continue
		}

		if !ok || (cur_val.Heartbeat < received_val.Heartbeat && (cur_val.Status == Alive || cur_val.Status == Suspect)) {
			if !ok || cur_val.Status != received_val.Status {
				log_cmd := fmt.Sprintf("From %s:%d (%d) - Node %s:%d (%d) %s", args.Sender.IP, args.Sender.Port, args.Sender.Version, received_key.IP, received_key.Port, received_key.Version, labels[received_val.Status])
				LogCommand(log_cmd, false)

				if received_val.Status == Suspect {
					suspect_mutex.Lock()
					suspect_list = append(suspect_list, SuspectItem{received_key, now})
					suspect_mutex.Unlock()
				}
			}

			membership_list[received_key] = MembershipValue{received_val.Heartbeat, now, received_val.Status}

			if INTRODUCER && received_val.Status == Failed {
				go RestartTask(received_key)
			}
		} else if cur_val.Heartbeat == received_val.Heartbeat {
			if (cur_val.Status == Alive && received_val.Status != Alive) || (cur_val.Status == Suspect && (received_val.Status == Failed || received_val.Status == Left)) {
				log_cmd := fmt.Sprintf("From %s:%d (%d) - Node %s:%d (%d) %s", args.Sender.IP, args.Sender.Port, args.Sender.Version, received_key.IP, received_key.Port, received_key.Version, labels[received_val.Status])
				LogCommand(log_cmd, false)

				membership_list[received_key] = MembershipValue{received_val.Heartbeat, now, received_val.Status}

				if INTRODUCER && received_val.Status == Failed {
					go RestartTask(received_key)
				}

				if received_val.Status == Suspect {
					suspect_mutex.Lock()
					suspect_list = append(suspect_list, SuspectItem{received_key, now})
					suspect_mutex.Unlock()
				}
			}
		} else if cur_val.Status != received_val.Status && ((received_val.Status == Failed && cur_val.Status != Left) || (received_val.Status == Left && cur_val.Status != Failed)) {
			log_cmd := fmt.Sprintf("From %s:%d (%d) - Node %s:%d (%d) %s", args.Sender.IP, args.Sender.Port, args.Sender.Version, received_key.IP, received_key.Port, received_key.Version, labels[received_val.Status])
			LogCommand(log_cmd, false)

			membership_list[received_key] = MembershipValue{received_val.Heartbeat, now, received_val.Status}

			if INTRODUCER && received_val.Status == Failed {
				go RestartTask(received_key)
			}
		}
	}
	member_mutex.Unlock()

	return nil
}

func HeartbeatReceiver() error {
	node := new(Node)
	rpc.Register(node)
	
	operator := new(Task)
	rpc.Register(operator)

	if INTRODUCER {
		introducer := new(Introducer)
		rpc.Register(introducer)

		member_mutex.Lock()
		heartbeat_mutex.Lock()
		membership_list[node_id] = MembershipValue{heartbeat_counter, time.Now().UnixMilli() - start_time, Alive} //put introducer into its own membership list first
		heartbeat_mutex.Unlock()
		member_mutex.Unlock()
	}
	rpc.HandleHTTP()

	l, e := net.Listen("tcp", ":"+strconv.Itoa(PORT+TASK))

	if e != nil {
		LogCommand("Listen error: "+e.Error(), true)
	} else {
		LogCommand(fmt.Sprintf("Ready to receive connections on %d", PORT+TASK), false)
		http.Serve(l, nil)
	}

	return nil
}

func SingleHeartbeat(status NodeStatus) {
	//status will ever only be left or active
	now := time.Now().UnixMilli() - start_time

	member_mutex.Lock()

	if membership_list[node_id].Status == Left {
		member_mutex.Unlock()
		return
	}

	if membership_list[node_id].Status == Failed {
		LogCommand("Suicide: Network declared me failed", true)
		return
	}

	//at this point, current mem_list status is active

	if len(membership_list) <= 1 {
		member_mutex.Unlock()
		return
	}

	member_copy := maps.Clone(membership_list)

	for k, v := range member_copy {
		if k == node_id {
			continue
		}

		if SUSPICION_ENABLED && v.Status == Alive && now-v.Timestamp >= FAILURE_INTERVAL_MS {
			membership_list[k] = MembershipValue{v.Heartbeat, now, Suspect}
			log_cmd := fmt.Sprintf("Node %s:%d (%d) suspected", k.IP, k.Port, k.Version)
			LogCommand(log_cmd, false)

			suspect_mutex.Lock()
			suspect_list = append(suspect_list, SuspectItem{k, now})
			suspect_mutex.Unlock()
		} else if (!SUSPICION_ENABLED && v.Status == Alive && now-v.Timestamp >= FAILURE_INTERVAL_MS+SUSPICION_INTERVAL_MS) || (v.Status == Suspect && now-v.Timestamp >= SUSPICION_INTERVAL_MS) {
			membership_list[k] = MembershipValue{v.Heartbeat, now, Failed}
			log_cmd := fmt.Sprintf("Node %s:%d (%d) failed", k.IP, k.Port, k.Version)
			LogCommand(log_cmd, false)

			if INTRODUCER {
				go RestartTask(k)
			}
		} else if (v.Status == Failed || v.Status == Left) && now-v.Timestamp >= CLEANUP_INTERVAL_MS {
			delete(membership_list, k)
			log_cmd := fmt.Sprintf("Deleted node %s:%d (%d) from membership list", k.IP, k.Port, k.Version)
			LogCommand(log_cmd, false)
		}
	}

	if len(membership_list) <= 1 {
		member_mutex.Unlock()
		return
	}

	heartbeat_mutex.Lock()
	heartbeat_counter++
	membership_list[node_id] = MembershipValue{heartbeat_counter, now, status}
	heartbeat_mutex.Unlock()

	//node_id in mem_list will not be altered

	member_copy = maps.Clone(membership_list)

	member_mutex.Unlock() //might need to revisit unblocking this early

	//has all the new updates

	member_copy_wo_us := maps.Clone(member_copy)
	for k, v := range member_copy {
		if k == node_id || v.Status == Failed || v.Status == Left {
			delete(member_copy_wo_us, k)
		}
	}

	for i := 0; i < min(len(member_copy_wo_us), B); i++ {
		t := rand.Intn(len(member_copy_wo_us))

		j := 0
		var vm NodeId
		for item := range member_copy_wo_us {
			if j == t {
				vm = item
				break
			}
			j++
		}

		client, err := rpc.DialHTTP("tcp", vm.IP+":"+strconv.Itoa(vm.Port))
		if err != nil {
			continue
		}

		defer client.Close()

		args := HeartbeatArgs{member_copy, node_id}
		var reply string

		err = client.Call("Node.ProcessHeartbeat", args, &reply)
		if err != nil {
			LogCommand("ProcessHeartbeat: "+err.Error(), false)
			continue
		}
	}
}

func HeartbeatSender() error {
	for {
		SingleHeartbeat(Alive)
		time.Sleep(time.Duration(HEARTBEAT_INTERVAL_MS * 1e6))
	}
}

func (f *Introducer) JoinNetwork(node NodeId, reply *JoinReply) error {
	if !INTRODUCER {
		return fmt.Errorf("Node is not the introducer")
	}

	original := node

	version_mutex.Lock()
	if val, ok := version_numbers[original]; ok {
		node.Version = val.Version + 1
	} else {
		node.Version = 1
	}

	version_numbers[original] = node
	version_mutex.Unlock()

	member_mutex.Lock()
	membership_list[node] = MembershipValue{0, time.Now().UnixMilli() - start_time, Alive}
	*reply = JoinReply{maps.Clone(membership_list), node.Version, SUSPICION_ENABLED, DROP_PERCENT}
	member_mutex.Unlock()

	log_cmd := fmt.Sprintf("Node %s:%d (%d) joined", node.IP, node.Port, node.Version)
	LogCommand(log_cmd, false)

	return nil
}

func Join() {
	if !INTRODUCER {
		introducer := "fa26-cs425-6101.cs.illinois.edu"

		client, err := rpc.DialHTTP("tcp", introducer+":"+strconv.Itoa(PORT-1))
		if err != nil {
			LogCommand("Dialing: "+err.Error(), true)
		}

		defer client.Close()

		member_mutex.Lock()
		var reply JoinReply
		err = client.Call("Introducer.JoinNetwork", node_id, &reply)
		if err != nil {
			LogCommand("Failed to connect to introducer: "+err.Error(), true)
		}

		now := time.Now().UnixMilli() - start_time
		membership_list = maps.Clone(reply.MemList)
		for k, v := range reply.MemList {
			membership_list[k] = MembershipValue{v.Heartbeat, now, v.Status}
		}

		node_id.Version = reply.Version
		SUSPICION_ENABLED = reply.SuspicionEnabled
		DROP_PERCENT = reply.DropPercent
		member_mutex.Unlock()
	} else {
		LogCommand("Run start: "+strings.Join(os.Args, " "), false)

		if len(os.Args) < 3 {
			LogCommand("1. Invalid argument count", false)
			return
		}

		var err error

		NUM_STAGES, err = strconv.Atoi(os.Args[1])
		if err != nil {
			LogCommand("2. Invalid startup format: "+err.Error(), false)
			return
		}

		if len(os.Args) < 8+2*NUM_STAGES {
			LogCommand("3. Invalid argument count", false)
			return
		}

		NUM_TASKS, err = strconv.Atoi(os.Args[2])
		if err != nil {
			LogCommand("4. Invalid startup format: "+err.Error(), false)
			return
		}

		SOURCE = os.Args[3+2*NUM_STAGES]
		DEST = os.Args[4+2*NUM_STAGES]
		ONCE, err = strconv.ParseBool(os.Args[5+2*NUM_STAGES])

		if err != nil {
			LogCommand("5. Invalid startup format: "+err.Error(), false)
			return
		}

		AUTOSCALE, err = strconv.ParseBool(os.Args[6+2*NUM_STAGES])

		if err != nil {
			LogCommand("6. Invalid startup format: "+err.Error(), false)
			return
		}

		INPUT_RATE, err = strconv.Atoi(os.Args[7+2*NUM_STAGES])

		if err != nil {
			LogCommand("7. Invalid startup format: "+err.Error(), false)
			return
		}

		if (AUTOSCALE && len(os.Args) != 10+2*NUM_STAGES) || (!AUTOSCALE && len(os.Args) != 8+2*NUM_STAGES) {
			LogCommand("8. Invalid argument count", false)
			return
		}

		if AUTOSCALE {
			LW, err = strconv.Atoi(os.Args[8+2*NUM_STAGES])
			if err != nil {
				LogCommand("9. Invalid startup format: "+err.Error(), false)
				return
			}
			
			HW, err = strconv.Atoi(os.Args[9+2*NUM_STAGES])
			if err != nil {
				LogCommand("10. Invalid startup format: "+err.Error(), false)
				return
			}
		}

		go AllocateTasks(os.Args[3:3+2*NUM_STAGES])
	}
}

func ListMem() string {
	to_print := "Node ID | Heartbeat | Timestamp | Status"
	member_mutex.Lock()
	for k, v := range membership_list {
		to_print = fmt.Sprintf("%s\n<%s, %d, %d> | %d | %d | %s", to_print, k.IP, k.Port, k.Version, v.Heartbeat, v.Timestamp, labels[v.Status])
	}
	member_mutex.Unlock()

	LogCommand(to_print, false)
	return to_print
}

func ListTasks() string {
	to_print := "Stage | Task | VM | PID | op_exe | Audit File"
	to_print = fmt.Sprintf("%s\nleader | 0 | %s | %d | (leader) | %s", to_print, leader_task.Node.IP, leader_task.PID, AuditFile(RUN, leader_task.Created, leader_task.VM, TASK))
	stage_mutex.Lock()
	for i, s := range stage_mapping {
		for j, t := range s.Tasks {
			to_print = fmt.Sprintf("%s\n%d | %d | %s | %d | %s | %s", to_print, i, j+1, t.Node.IP, t.PID, s.Args.Executable, AuditFile(RUN, t.Created, t.VM, t.Node.Port-PORT))
		}
	}
	stage_mutex.Unlock()

	LogCommand(to_print, false)
	return to_print
}

func TerminateRun() string {
	stage_mutex.Lock()
	for i, s := range stage_mapping {
		for j, t := range s.Tasks {
			LogCommand(fmt.Sprintf("Task end: stage %d task %d, VM %s, PID %d, op_exe %s", i, j+1, t.Node.IP, t.PID, s.Args.Executable), false)
		}
	}
	stage_mutex.Unlock()

	LogCommand("Run end: "+strings.Join(os.Args, " "), false)
	return "terminate_run complete"
}

func AuditFile(run int64, created int64, vm int, task int) string {
	home, _ := os.UserHomeDir()
	return fmt.Sprintf("%s%s/src/rainstorm/machine.%d.%d.%d.%d.log", home, REPO_ROOT, run, created, vm, task)
}

func ListSelf() string {
	heartbeat_mutex.Lock()
	to_print := fmt.Sprintf("Node ID: <%s, %d, %d>, Heartbeat_Counter: %d", node_id.IP, node_id.Port, node_id.Version, heartbeat_counter)
	heartbeat_mutex.Unlock()
	LogCommand(to_print, false)
	return to_print
}

func DisplaySuspects() string {
	to_print := ""
	suspect_mutex.Lock()
	for _, e := range suspect_list {
		to_print = fmt.Sprintf("%s\n[%dms]: <%s, %d, %d>", to_print, e.Timestamp, e.Node.IP, e.Node.Port, e.Node.Version)
	}
	suspect_mutex.Unlock()
	return to_print
}

func (f *Node) ReceiveCommand(command_payload shared.CommandPayload, reply *shared.ResultPayload) error {
	*reply = shared.ResultPayload{
		Result: "Command Received but not executed (either failure or invalid command)",
		Data:   []byte{},
	}
	command_params := command_payload.Command
	command_params_split := strings.Split(command_params, " ")
	cmd := ""

	if len(command_params_split) <= 0 {
		LogCommand(reply.Result, false)
		return nil
	}

	cmd = command_params_split[0]

	LogCommand(command_params, false)
	switch cmd {
	//mp 2 commands
	case "exit":
		reply.Result = fmt.Sprintf("Node ID: <%s, %d, %d> Failed", node_id.IP, node_id.Port, node_id.Version)
		wg.Done()
	case "list_mem":
		reply.Result = ListMem()
	case "list_self":
		reply.Result = ListSelf()
	case "leave":
		reply.Result = fmt.Sprintf("Node ID: <%s, %d, %d> Left", node_id.IP, node_id.Port, node_id.Version)
		wg.Done()
	case "display_suspects":
		reply.Result = DisplaySuspects()
	case "switch":
		if len(command_params_split) != 2 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		mode := command_params_split[1]
		if mode == "suspect" {
			SUSPICION_ENABLED = true
			reply.Result = fmt.Sprintf("Node ID: <%s, %d, %d> Suspicion Enabled", node_id.IP, node_id.Port, node_id.Version)
		} else if mode == "nosuspect" {
			SUSPICION_ENABLED = false
			reply.Result = fmt.Sprintf("Node ID: <%s, %d, %d> Suspicion Disabled", node_id.IP, node_id.Port, node_id.Version)
		} else {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
	case "display_protocol":
		if SUSPICION_ENABLED {
			reply.Result = "Suspicion Enabled"
		} else {
			reply.Result = "Suspicion Disabled"
		}
	case "set_drop_rate":
		if len(command_params_split) != 2 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		mode := command_params_split[1]
		float_param, err := strconv.ParseFloat(mode, 32)
		if err != nil {
			LogCommand(reply.Result, false)
			return err
		}
		DROP_PERCENT = float_param
		reply.Result = fmt.Sprintf("Drop rate adjusted to %f%%", DROP_PERCENT)
	
	//mp4 commands
	case "list_tasks":
		/*
		3) list_tasks: query the leader process and output info about all streaming tasks. For
		each task process, output its VM, PID, op_exe, and local audit trail filename.
		*/
		reply.Result = ListTasks()
	case "dump_log":
		/*
		5) dump_log <VM-id> <PID> <filename>: given a streaming task’s VM and PID,
		generate the task’s log by concatenating the corresponding DKVS entries, and write it to
		<filename>.
		*/
		if len(command_params_split) != 4 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		vm_id, err_vm := strconv.Atoi(command_params_split[1])
		pid, err_pid := strconv.Atoi(command_params_split[2])
		if err_vm != nil || err_pid != nil {
			reply.Result = "Usage: dump_log <VM-id> <PID> <filename>"
			reply.Error = true
			return nil
		}
		result, data, err := DumpLog(vm_id, pid)
		reply.Result = result
		reply.Data = data
		if err != nil {
			reply.Result = err.Error()
			reply.Error = true
		}
	case "final_stage_output":
		/*
		6) final_stage_output <DKVS_dest_file>: Generate the final output file by
		concatenating the values from the DKVS entries output by tasks of the final stage.
		*/
		if len(command_params_split) != 2 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		result, data, err := FinalStageOutput(command_params_split[1])
		reply.Result = result
		reply.Data = data
		if err != nil {
			reply.Result = err.Error()
			reply.Error = true
		}
	case "terminate_run":
		/*
		7) terminate_run: Since streaming applications don’t have a termination condition,
		RainStorm tasks will run forever. This command either explicitly kills or gracefully shuts
		down MP4 processes on all VMs after a run completes. You will need this command for
		your own experiments, and when we switch between tests of the demo.
		*/
		reply.Result = TerminateRun()
	default:
		LogCommand("Invalid command", false)
	}

	return nil
}

func main() {
	USER = os.Getenv("USER")
	INTRODUCER, _ = strconv.ParseBool(os.Getenv("INTRODUCER"))
	VM, _ = strconv.Atoi(os.Getenv("VM"))
	task := os.Getenv("TASK")

	var err error
	TASK, err = strconv.Atoi(task)
	if err != nil {
		TASK = 0
	}

	start_time = time.Now().UnixMilli()

	if INTRODUCER {
		RUN = start_time
		CREATED = start_time
	} else {
		RUN, _ = strconv.ParseInt(os.Getenv("RUN"), 10, 64)
		CREATED, err = strconv.ParseInt(os.Getenv("CREATED"), 10, 64)
		if err != nil {
			CREATED = start_time
		}
	}

	// logging setup
	log_file_name := AuditFile(RUN, CREATED, VM, TASK)

	f, err := os.OpenFile(log_file_name, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("Error opening file: %v", err)
	}
	defer f.Close()

	log.SetOutput(f)
	log.SetFlags(0)
	// end logging

	vm := fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", VM)

	membership_list = make(map[NodeId]MembershipValue)
	version_numbers = make(map[NodeId]NodeId)
	node_id = NodeId{vm, PORT+TASK, 0}
	if INTRODUCER {
		leader_task = TaskInfo{node_id, VM, os.Getpid(), CREATED}
	}

	if INTRODUCER {
		node_id.Version = 1
	}

	//start up the heartbeat receiver (server)
	wg.Add(1)
	go HeartbeatReceiver()

	//ask introducer to join network
	Join()

	//start up the heartbeat sender (client)
	go HeartbeatSender()

	wg.Wait()
}

