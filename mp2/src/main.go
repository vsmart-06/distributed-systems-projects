package main

import (
	"fmt"
	"log"
	"maps"
	"math/rand"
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
	IP string 
	Port int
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
	Alive: "alive",
	Failed: "failed",
	Left: "left",
	Suspect: "suspect",
}

type JoinReply struct {
	MemList map[NodeId]MembershipValue
	Version int64
	SuspicionEnabled bool
	DropPercent float64
}

type MembershipValue struct {
	Heartbeat int
	Timestamp int64
	Status NodeStatus
}

type HeartbeatArgs struct {
	MemList map[NodeId]MembershipValue
	Sender NodeId
}

type SuspectItem struct {
	Node NodeId
	Timestamp int64
}

var member_mutex sync.Mutex
var version_mutex sync.Mutex
var suspect_mutex sync.Mutex
var wg sync.WaitGroup

type Node int64
type Introducer int64

var INTRODUCER bool = false
var VM int

var suspect_list []SuspectItem
var membership_list map[NodeId]MembershipValue
var version_numbers map[NodeId]NodeId
var heartbeat_counter int = 0
var node_id NodeId
var SUSPICION_ENABLED bool = false
var DROP_PERCENT float64 = 0
var start_time int64 = 0 

const B int = 3
const HEARTBEAT_INTERVAL_MS int64 = 750
const PORT int = 4250
const FAILURE_INTERVAL_MS int64 = 2000
const SUSPICION_INTERVAL_MS int64 = 1000
const CLEANUP_INTERVAL_MS int64 = 6000

func LogCommand(output string, fatal bool) {
	now := time.Now()

	fmt.Printf("[%s, %d] %s\n", now.Local(), now.UnixMilli()-start_time, output)
	output = fmt.Sprintf("Local Time: %d, %s", now.UnixMilli()-start_time, output)
	if (fatal) {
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

	now := time.Now().UnixMilli()-start_time

	member_mutex.Lock()

	status, present := membership_list[args.Sender]
	if present && (status.Status == Failed || status.Status == Left) {
		member_mutex.Unlock()
		return nil
	}

	for received_key, received_val := range args.MemList {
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
		} else if cur_val.Heartbeat == received_val.Heartbeat {
			if (cur_val.Status == Alive && received_val.Status != Alive) || (cur_val.Status == Suspect && (received_val.Status == Failed || received_val.Status == Left)) {
				log_cmd := fmt.Sprintf("From %s:%d (%d) - Node %s:%d (%d) %s", args.Sender.IP, args.Sender.Port, args.Sender.Version, received_key.IP, received_key.Port, received_key.Version, labels[received_val.Status])
				LogCommand(log_cmd, false)

				membership_list[received_key] = MembershipValue{received_val.Heartbeat, now, received_val.Status}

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
		}
	}
	member_mutex.Unlock()

	return nil;
}

func HeartbeatReceiver() error {
	node := new(Node)
	rpc.Register(node)
	if INTRODUCER {
		introducer := new(Introducer)
		rpc.Register(introducer)

		member_mutex.Lock()
		membership_list[node_id] = MembershipValue{heartbeat_counter, time.Now().UnixMilli() - start_time, Alive} //put introducer into its own membership list first
		member_mutex.Unlock()
	}
	rpc.HandleHTTP()

	l, e := net.Listen("tcp", ":"+strconv.Itoa(PORT))
    if e != nil {
		LogCommand("Listen error: "+e.Error(), true)
	} else {
		LogCommand("Ready to receive connections...", false)
		http.Serve(l, nil)
	}

	return nil
}

func SingleHeartbeat(status NodeStatus) {
	//status will ever only be left or active
	now := time.Now().UnixMilli()-start_time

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

		if (SUSPICION_ENABLED && v.Status == Alive && now-v.Timestamp >= FAILURE_INTERVAL_MS) {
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

	heartbeat_counter++
	membership_list[node_id] = MembershipValue{heartbeat_counter, now, status} 
	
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
		var vm string;
		for item := range member_copy_wo_us {
			if j == t {
				vm = item.IP
				break
			}
			j++
		}

		client, err := rpc.DialHTTP("tcp", vm+":"+strconv.Itoa(PORT))
		if err != nil {
			continue
		}

		args := HeartbeatArgs{member_copy, node_id}
		var reply string;

		err = client.Call("Node.ProcessHeartbeat", args, &reply)
		client.Close()
		if err != nil {
			LogCommand("ProcessHeartbeat: "+err.Error(), false)
			continue
		}
	}
}

func HeatbeatSender() error {
	for {
		SingleHeartbeat(Alive)
		time.Sleep(time.Duration(HEARTBEAT_INTERVAL_MS * 1e6))
	}
}

func (f *Introducer) JoinNetwork(node NodeId, reply *JoinReply) error {
	original := node

	version_mutex.Lock()
	if val, ok := version_numbers[original]; ok {
		node.Version = val.Version+1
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

	return nil;
}

func Join() {
	if !INTRODUCER {
		introducer := "fa26-cs425-6101.cs.illinois.edu"
		
		client, err := rpc.DialHTTP("tcp", introducer+":"+strconv.Itoa(PORT))
		if err != nil {
			LogCommand("Dialing: "+err.Error(), true)
		}

		member_mutex.Lock()
		var reply JoinReply
		err = client.Call("Introducer.JoinNetwork", node_id, &reply)
		client.Close()
		if err != nil {
			LogCommand("Failed to connect to introducer: "+err.Error(), true)
		}
		
		now := time.Now().UnixMilli()-start_time
		membership_list = maps.Clone(reply.MemList)
		for k, v := range reply.MemList {
			membership_list[k] = MembershipValue{v.Heartbeat, now, v.Status}
		}

		node_id.Version = reply.Version
		SUSPICION_ENABLED = reply.SuspicionEnabled
		DROP_PERCENT = reply.DropPercent
		member_mutex.Unlock()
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

func ListSelf() string {
	to_print := fmt.Sprintf("Node ID: <%s, %d, %d>, Heartbeat_Counter: %d", node_id.IP, node_id.Port, node_id.Version, heartbeat_counter)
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

func (f *Node) ReceiveCommand(command_params string, reply *string) error {
	*reply = "Command Received but not executed (either failure or invalid command)"
	command_params_split := strings.Split(command_params, " ")
	cmd := "" 
	param := ""
	if len(command_params_split) == 2 {
		cmd = command_params_split[0]
		param = command_params_split[1]
	} else if len(command_params_split) == 1 {
		cmd = command_params_split[0]
	} else {
		return nil
	}
	
	switch cmd {
		case "exit":
			LogCommand("exit", false)
			*reply = fmt.Sprintf("Node ID: <%s, %d, %d> Failed", node_id.IP, node_id.Port, node_id.Version)
			wg.Done()
		case "list_mem":
			LogCommand("list_mem", false)
			*reply = ListMem()
		case "list_self":
			LogCommand("list_self", false)
			*reply = ListSelf()
		case "leave":
			LogCommand("leave", false)
			SingleHeartbeat(Left)
			*reply = fmt.Sprintf("Node ID: <%s, %d, %d> Left", node_id.IP, node_id.Port, node_id.Version)
			wg.Done()
		case "display_suspects":
			LogCommand("display_suspects", false)
			*reply = DisplaySuspects()
		case "switch":
			if param == "suspect" {
				LogCommand("switch suspect", false)
				SUSPICION_ENABLED = true
				*reply = fmt.Sprintf("Node ID: <%s, %d, %d> Suspicion Enabled", node_id.IP, node_id.Port, node_id.Version)
			} else if param == "nosuspect" {
				LogCommand("switch suspect", false)
				SUSPICION_ENABLED = false
				*reply = fmt.Sprintf("Node ID: <%s, %d, %d> Suspicion Disabled", node_id.IP, node_id.Port, node_id.Version)
			} else {
				return nil
			}
		case "display_protocol":
			LogCommand("display_protocol", false)
			if SUSPICION_ENABLED {
				*reply = "Suspicion Enabled"
			} else {
				*reply = "Suspicion Disabled"
			}
		case "set_drop_rate":
			LogCommand("set_drop_rate", false)
			float_param, err := strconv.ParseFloat(param, 32)
			if err != nil {
				return err
			}
			DROP_PERCENT = float_param
			*reply = fmt.Sprintf("Drop rate adjusted to %f%%", DROP_PERCENT)
		default:
			LogCommand("invalid command", false)
	}

	return nil
}

func main() {
	INTRODUCER, _ = strconv.ParseBool(os.Getenv("INTRODUCER"))
	VM, _ = strconv.Atoi(os.Getenv("VM"))
	start_time = time.Now().UnixMilli()

	// logging setup
	log_file_name := fmt.Sprintf("machine.%d.log", VM)

	f, err := os.OpenFile(log_file_name, os.O_RDWR | os.O_CREATE | os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("Error opening file: %v", err)
	}
	defer f.Close()

	log.SetOutput(f)
	// end logging

	vm := fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", VM)
	
	membership_list = make(map[NodeId]MembershipValue)	
	version_numbers = make(map[NodeId]NodeId)
	node_id = NodeId{vm, PORT, 0} 
	
	if INTRODUCER {
		node_id.Version = 1
	}

	//start up the heartbeat receiver (server)
	wg.Add(1)
	go HeartbeatReceiver()

	//ask introducer to join network
	Join()

	//start up the heartbeat sender (client)
	go HeatbeatSender()

	wg.Wait()
}