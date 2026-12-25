package main

import (
	"crypto/sha1"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"log"
	"maps"
	"math"
	"math/rand"
	"mp3/shared"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"slices"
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

type StoreArgs struct {
	Key   string
	Value StoreValue
}

type StoreValue struct {
	Value     []byte
	Timestamp int64
	Error     error
}

type GetAck struct {
	Node  NodeId
	Value StoreValue
}

type StoreAck struct {
	Node    NodeId
	Success bool
}

type PersistentState struct {
	KVStore     map[string]int64
	R           int
	W           int
	STRONG      bool
	READ_REPAIR bool
}

var member_mutex sync.Mutex
var version_mutex sync.Mutex
var suspect_mutex sync.Mutex
var consistency_mutex sync.Mutex
var heartbeat_mutex sync.Mutex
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
var SUSPICION_ENABLED bool = true
var DROP_PERCENT float64 = 0
var start_time int64 = 0

var kv_store map[string]int64

const B int = 3
const HEARTBEAT_INTERVAL_MS int64 = 750
const PORT int = 4250
const FAILURE_INTERVAL_MS int64 = 2000

var SUSPICION_INTERVAL_MS int64 = math.MaxInt64

const CLEANUP_INTERVAL_MS int64 = 6000

const RING_M = 10
const REPLICATION = 5

var R int = 2
var W int = 2
var READ_REPAIR bool = false
var STRONG bool = false

const REPO_ROOT string = "/fa26_cs425_.group-mp_.team-61/mp3"

func EncodeVersion(timestamp int64, vm_num int64) int64 {
	return timestamp*100 + vm_num
}

func DecodeVersion(encoded int64) (int64, int64) {
	return encoded / 100, encoded % 100
}

func LogCommand(output string, fatal bool) {
	now := time.Now()

	fmt.Printf("[%s, %d] %s\n", now.Local(), now.UnixMilli()-start_time, output)
	output = fmt.Sprintf("Local Time: %d, %s", now.UnixMilli()-start_time, output)
	if fatal {
		log.Fatalln(output)
	} else {
		log.Println(output)
	}
}

func LoadPersistentState() error {
	home, _ := os.UserHomeDir()
	repo_root := home + REPO_ROOT
	file, err := os.Open(repo_root + "/src/data/persistent_state.gob")

	if err != nil {
		LogCommand("File opening: "+err.Error(), false)
		return err
	}

	defer file.Close()

	var gob_dec PersistentState

	dec := gob.NewDecoder(file)

	err = dec.Decode(&gob_dec)

	if err != nil {
		LogCommand("Gob decode: "+err.Error(), false)
		return err
	}

	consistency_mutex.Lock()
	kv_store = gob_dec.KVStore
	if kv_store == nil {
		kv_store = make(map[string]int64)
	}
	
	R = gob_dec.R
	W = gob_dec.W
	STRONG = gob_dec.STRONG
	READ_REPAIR = gob_dec.READ_REPAIR
	consistency_mutex.Unlock()

	return nil
}

func StorePersistentState() error {
	home, _ := os.UserHomeDir()
	repo_root := home + REPO_ROOT
	file, err := os.Create(repo_root + "/src/data/persistent_state.gob")

	if err != nil {
		LogCommand("File creation: "+err.Error(), false)
		return err
	}

	defer file.Close()

	enc := gob.NewEncoder(file)

	consistency_mutex.Lock()
	gob_enc := PersistentState{kv_store, R, W, STRONG, READ_REPAIR}
	err = enc.Encode(&gob_enc)
	consistency_mutex.Unlock()

	if err != nil {
		LogCommand("Gob encode: "+err.Error(), false)
		return err
	}

	return nil
}

func WriteBytes(filename string, bytes []byte) error {
	home, _ := os.UserHomeDir()
	repo_root := home + REPO_ROOT
	file, err := os.Create(repo_root + "/src/data/" + filename)

	if err != nil {
		LogCommand("File creation: "+err.Error(), false)
		return err
	}

	defer file.Close()

	_, err = file.Write(bytes)

	if err != nil {
		LogCommand("File writing: "+err.Error(), false)
	}

	return err
}

func ReadBytes(filename string) ([]byte, error) {
	home, _ := os.UserHomeDir()
	repo_root := home + REPO_ROOT
	data, err := os.ReadFile(repo_root + "/src/data/" + filename)

	if err != nil {
		LogCommand("File reading: "+err.Error(), false)
		return []byte{}, err
	}

	return data, err
}

func RingPosition(key string) uint64 {
	id := sha1.Sum([]byte(key))
	ring_id := binary.BigEndian.Uint64(id[:]) % uint64(math.Pow(2, RING_M))

	return ring_id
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

	return nil
}

func (f *Node) StoreKey(data StoreArgs, reply *string) error {
	if IsDropped() {
		LogCommand("Message was dropped", false)
		return fmt.Errorf("Message was dropped")
	}

	LogCommand("received put " + data.Key, false)
	defer LogCommand("responded put " + data.Key, false)

	var err error = nil

	consistency_mutex.Lock()
	if value, ok := kv_store[data.Key]; !ok || value <= data.Value.Timestamp {
		if value < data.Value.Timestamp {
			kv_store[data.Key] = data.Value.Timestamp
			err = WriteBytes(data.Key, data.Value.Value)
		} else {
			*reply = "Already contains same timestamp version for key "+data.Key
		}

		consistency_mutex.Unlock()

		if value < data.Value.Timestamp && err == nil {
			err = StorePersistentState()
			if err == nil {
				*reply = data.Key+" written successfully"
			} else {
				*reply = fmt.Sprintf("StoreKV error: %s", err.Error())
			}
		} else if err != nil {
			*reply = fmt.Sprintf("Writing error: %s", err.Error())
		}
	} else {
		*reply = "Newer version of file exists for "+data.Key
		consistency_mutex.Unlock()

		LogCommand(*reply, false)

		return fmt.Errorf("%s", *reply)
	}

	LogCommand(*reply, false)

	return err
}

// Experiment only so no extra safeguards
func (f *Node) StoreBulk(data []StoreArgs, reply *string) error {
	consistency_mutex.Lock()

	for _, item := range data {
		kv_store[item.Key] = item.Value.Timestamp
		err := WriteBytes(item.Key, item.Value.Value)

		if err != nil {
			LogCommand(fmt.Sprintf("Store bulk: %s", err.Error()), false)
		}
	}

	consistency_mutex.Unlock()

	err := StorePersistentState()

	if err == nil {
		*reply = "Bulk stores written successfully"
	} else {
		*reply = err.Error()
	}

	return err
}

func (f *Node) FetchKey(key string, reply *StoreValue) error {
	if IsDropped() {
		LogCommand("Message was dropped", false)
		return fmt.Errorf("Message was dropped")
	}

	LogCommand("received get " + key, false)
	defer LogCommand("responded get " + key, false)

	consistency_mutex.Lock()

	if value, ok := kv_store[key]; ok {
		bytes, err := ReadBytes(key)

		if err == nil {
			*reply = StoreValue{bytes, value, nil}
		}

		LogCommand(fmt.Sprintf("Found %s with timestamp %d", key, value), false)

		consistency_mutex.Unlock()
		return err
	}

	consistency_mutex.Unlock()

	LogCommand(fmt.Sprintf("Key %s not found", key), false)

	return fmt.Errorf("NOT_FOUND")
}

func HeartbeatReceiver() error {
	node := new(Node)
	rpc.Register(node)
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
		var vm string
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

func HeatbeatSender() error {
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

		client, err := rpc.DialHTTP("tcp", introducer+":"+strconv.Itoa(PORT))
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

// maps ring idx position to the vm number. Also returns sorted ring idx positions
func IdNodeMapping() (map[uint64]NodeId, []uint64) {
	var ids []uint64
	id_node := make(map[uint64]NodeId)

	member_mutex.Lock()
	for k := range membership_list {
		id := RingPosition(k.IP)

		ids = append(ids, id)
		id_node[id] = k
	}
	member_mutex.Unlock()

	slices.SortFunc(ids, func(a, b uint64) int {
		return int(a - b)
	})

	return id_node, ids
}

// Finds the idx of the array of sorted node id positions that holds the key
func KeyOwner(key string, id_node map[uint64]NodeId, ids []uint64) int {
	ring_id := RingPosition(key)

	pos := 0
	for i := 0; i < len(ids); i++ {
		if ids[i] >= ring_id {
			pos = i
			break
		}
	}

	return pos
}

func GoStore(node NodeId, key string, value StoreValue, channel chan StoreAck) error {
	client, err := rpc.DialHTTP("tcp", node.IP+":4250")
	if err != nil {
		channel <- StoreAck{node, false}
		LogCommand(fmt.Sprintf("VM %s: Dialing: %s\n", node.IP, err.Error()), false)
		return err
	}

	defer client.Close()

	var reply string
	err = client.Call("Node.StoreKey", StoreArgs{key, value}, &reply)

	if err == nil {
		channel <- StoreAck{node, true}
	} else {
		channel <- StoreAck{node, false}
		LogCommand("Store RPC: "+err.Error(), false)
	}

	return err
}

func PutStrong(key string, value StoreValue) (string, error) {
	latest := GetPhase(key)

	if latest.Timestamp < 0 {
		return "", latest.Error
	}

	tp, _ := DecodeVersion(latest.Timestamp)

	value.Timestamp = EncodeVersion(tp+1, int64(VM))

	ret, success := SetPhase(key, value)

	if !success {
		return ret, fmt.Errorf("Failed to store on majority")
	}

	return ret, nil
}

func PutEventual(key string, value StoreValue) (string, error) {
	id_node, ids := IdNodeMapping()

	pos := KeyOwner(key, id_node, ids)

	channel := make(chan StoreAck, REPLICATION)

	for range min(REPLICATION, len(ids)) {
		node := id_node[ids[pos]]

		go GoStore(node, key, value, channel)

		pos++
		pos %= len(ids)
	}

	to_print := ""
	received := 0
	failed := false

	consistency_mutex.Lock()
	w := W
	consistency_mutex.Unlock()

	for i := 0; i < min(w, len(ids), REPLICATION); i++ {
		if received == min(REPLICATION, len(ids)) {
			failed = true
			break
		}

		x := <-channel
		received++

		if !x.Success {
			i--
		} else {
			to_print = fmt.Sprintf("%s\nNode %s acked put", to_print, x.Node.IP)
		}
	}

	if failed {
		return to_print, fmt.Errorf("Failed to put to W nodes")
	}

	return to_print, nil
}

func PutKey(key string, value StoreValue) (string, error) {
	id := RingPosition(key)

	var ret string
	var err error

	consistency_mutex.Lock()
	if STRONG {
		consistency_mutex.Unlock()
		ret, err = PutStrong(key, value)
	} else {
		consistency_mutex.Unlock()
		ret, err = PutEventual(key, value)
	}

	if err != nil {
		ret = fmt.Sprintf("Status: %s, Key ID: %d\n%s", err, id, ret)
	} else {
		ret = fmt.Sprintf("Status: Added, Key ID: %d\n%s", id, ret)
	}

	return ret, err
}

func GoFetch(node NodeId, key string, channel chan GetAck) error {
	client, err := rpc.DialHTTP("tcp", node.IP+":4250")
	if err != nil {
		channel <- GetAck{node, StoreValue{[]byte{}, -1, err}}
		LogCommand(fmt.Sprintf("VM %s: Dialing: %s\n", node.IP, err.Error()), false)
		return err
	}

	defer client.Close()

	var bytes StoreValue
	err = client.Call("Node.FetchKey", key, &bytes)

	if err == nil {
		channel <- GetAck{node, bytes}
	} else {
		if err.Error() == "NOT_FOUND" {
			channel <- GetAck{node, StoreValue{[]byte{}, 0, err}}
		} else {
			channel <- GetAck{node, StoreValue{[]byte{}, -1, err}}
		}
		LogCommand("Fetch RPC: "+err.Error(), false)
	}

	return err
}

func ReadRepair(key string, maxi StoreValue, channel chan GetAck, pos int, received []GetAck) {
	id_node, ids := IdNodeMapping()
	
	rem := min(REPLICATION, len(ids))-len(received)

	for i := 0; i < rem; i++ {
		b := <-channel

		received = append(received, b)
		
		if b.Value.Timestamp > maxi.Timestamp {
			maxi = b.Value
		}
	}

	reachable_replicas := ""
	for _, g := range received {
		if g.Value.Timestamp > 0 {
			timestamp, _ := DecodeVersion(g.Value.Timestamp)
			reachable_replicas = fmt.Sprintf("%s\nReceived from node %s, timestamp %d", reachable_replicas, g.Node.IP, timestamp)
		} else if (g.Value.Timestamp == 0) {
			reachable_replicas = fmt.Sprintf("%s\nReceived from node %s, NOT_FOUND", reachable_replicas, g.Node.IP)
		} else {
			reachable_replicas = fmt.Sprintf("%s\nNode %s unreachable", reachable_replicas, g.Node.IP)
		}
	}

	LogCommand(reachable_replicas, false)

	latest := make(map[string]bool)
	for _, g := range received {
    	latest[g.Node.IP] = g.Value.Timestamp == maxi.Timestamp
	}

	repairs := ""
	if maxi.Timestamp > 0 {
		store_channel := make(chan StoreAck, REPLICATION)
		for range min(REPLICATION, len(ids)) {
			go GoStore(id_node[ids[pos]], key, maxi, store_channel)

			pos++
			pos %= len(ids)
		}

		for range min(REPLICATION, len(ids)) {
			ack := <-store_channel
			if ack.Success && !latest[ack.Node.IP] {
				repairs = fmt.Sprintf("%s\nRepaired at node %s", repairs, ack.Node.IP)
			}
		}
	}

	LogCommand(repairs, false)
}

func GetKey(key string) StoreValue {
	consistency_mutex.Lock()
	if STRONG {
		consistency_mutex.Unlock()
		return GetStrong(key)
	}
	consistency_mutex.Unlock()
	return GetEventual(key)
}

func GetStrong(key string) StoreValue {
	var to_return StoreValue = GetPhase(key)
	if to_return.Timestamp > 0 {
		if _, success := SetPhase(key, to_return); !success {
			return StoreValue{[]byte{}, -1, fmt.Errorf("Failed to store on majority")}
		}
	}
	return to_return
}

func GetEventual(key string) StoreValue {
	id_node, ids := IdNodeMapping()

	pos := KeyOwner(key, id_node, ids)

	channel := make(chan GetAck, REPLICATION)

	start := pos

	for range min(REPLICATION, len(ids)) {
		node := id_node[ids[pos]]

		go GoFetch(node, key, channel)

		pos++
		pos %= len(ids)
	}

	maxi := StoreValue{[]byte{}, 0, fmt.Errorf("NOT_FOUND")}
	var received []GetAck
	failed := false

	consistency_mutex.Lock()
	r := R
	consistency_mutex.Unlock()

	for i := 0; i < min(r, len(ids), REPLICATION); i++ {
		if len(received) == min(len(ids), REPLICATION) {
			failed = true
			break
		}

		b := <-channel

		received = append(received, b)

		if b.Value.Timestamp < 0 {
			i--
			continue
		}

		if b.Value.Timestamp > maxi.Timestamp {
			maxi = b.Value
		}
	}

	if failed {
		maxi = StoreValue{[]byte{}, -1, fmt.Errorf("Failed to get from R nodes")}
	}

	if !failed && READ_REPAIR && !STRONG {
		go ReadRepair(key, maxi, channel, start, received)
	}

	if maxi.Error == nil {
		timestamp, vm_num := DecodeVersion(maxi.Timestamp)
		LogCommand(fmt.Sprintf("FOUND: Version (Timestamp: %d, VM: %d)", timestamp, vm_num), false)
	} else if !failed {
		LogCommand("NOT_FOUND", false)
	}

	return maxi
}

func GetPhase(key string) StoreValue {
	id_node, ids := IdNodeMapping()

	pos := KeyOwner(key, id_node, ids)

	channel := make(chan GetAck, REPLICATION)

	for range min(REPLICATION, len(ids)) {
		node := id_node[ids[pos]]

		go GoFetch(node, key, channel)

		pos++
		pos %= len(ids)
	}

	maxi := StoreValue{[]byte{}, 0, fmt.Errorf("NOT_FOUND")}
	received := 0
	failed := false
	for i := 0; i < int(math.Ceil(float64(min(REPLICATION, len(ids))+1)/2)); i++ {
		if received == min(REPLICATION, len(ids)) {
			failed = true
			break
		}

		b := <-channel
		received++

		if b.Value.Timestamp < 0 {
			i--
			continue
		}

		if b.Value.Timestamp > maxi.Timestamp {
			maxi = b.Value
		}
	}

	if failed {
		maxi = StoreValue{[]byte{}, -1, fmt.Errorf("Failed to get from majority")}
	}

	return maxi
}

func SetPhase(key string, value StoreValue) (string, bool) {
	id_node, ids := IdNodeMapping()

	pos := KeyOwner(key, id_node, ids)

	channel := make(chan StoreAck, REPLICATION)

	for range min(REPLICATION, len(ids)) {
		node := id_node[ids[pos]]

		go GoStore(node, key, value, channel)

		pos++
		pos %= len(ids)
	}

	acked_nodes := ""

	received := 0
	failed := false
	for i := 0; i < int(math.Ceil(float64(min(REPLICATION, len(ids))+1)/2)); i++ {
		if received == min(REPLICATION, len(ids)) {
			failed = true
			break
		}

		ack := <-channel
		received++
		if !ack.Success {
			i--
		} else {
			acked_nodes = fmt.Sprintf("%s\nNode %s acked put", acked_nodes, ack.Node.IP)
		}
	}

	return acked_nodes, !failed
}

func GetFromReplica(vm string, key string) StoreValue {
	channel := make(chan GetAck, REPLICATION)

	found := false

	member_mutex.Lock()
	for k := range membership_list {
		if k.IP == vm {
			go GoFetch(k, key, channel)
			found = true
			break
		}
	}
	member_mutex.Unlock()

	ret := GetAck{Value: StoreValue{[]byte{}, -1, fmt.Errorf("Node %s not in system", vm)}}
	if found {
		ret = <-channel
	}

	return ret.Value
}

func Ls(key string) string {
	key_id := RingPosition(key)
	to_print := fmt.Sprintf("Key: %s, Key Ring ID: %d", key, key_id)
	LogCommand(to_print, false) //remove later

	id_node, ids := IdNodeMapping()
	pos := KeyOwner(key, id_node, ids)

	for range min(REPLICATION, len(ids)) {
		id := ids[pos]
		node := id_node[id]

		to_print = fmt.Sprintf("%s\nNode IP: %s, Node Ring ID: %d", to_print, node.IP, id)

		pos++
		pos %= len(ids)
	}

	LogCommand(to_print, false)
	return to_print
}

func ListStore() string {
	id := RingPosition(node_id.IP)
	to_print := fmt.Sprintf("Node IP: %s, Node Ring ID: %d", node_id.IP, id)

	consistency_mutex.Lock()
	for k := range kv_store {
		id = RingPosition(k)
		to_print = fmt.Sprintf("%s\nKey: %s, Key Ring ID: %d", to_print, k, id)
	}
	consistency_mutex.Unlock()

	return to_print
}

func ListMemIds() string {
	to_print := "Node ID | Node Ring ID | Heartbeat | Timestamp | Status"

	id_node, ids := IdNodeMapping()

	member_mutex.Lock()
	for _, v := range ids {
		key, val := id_node[v], membership_list[id_node[v]]
		to_print = fmt.Sprintf("%s\n<%s, %d, %d> | %d | %d | %d | %s", to_print, key.IP, key.Port, key.Version, v, val.Heartbeat, val.Timestamp, labels[val.Status])
	}
	member_mutex.Unlock()

	LogCommand(to_print, false)
	return to_print
}

func ConsistencyReset() error {
	consistency_mutex.Lock()
	for k := range kv_store {
		delete(kv_store, k)
	}
	consistency_mutex.Unlock()

	err := StorePersistentState()

	if err != nil {
		LogCommand(err.Error(), false)
	}

	return err
}

// Experiment only so no safeguards
func ExperimentPreload(start int, end int, num_bytes int) error {
	id_node, ids := IdNodeMapping()

	batches := make(map[NodeId][]StoreArgs)
	for i := start; i < end; i++ {
		key := strconv.Itoa(i)

		value := make([]byte, num_bytes)
        rand.Read(value)

		pos := KeyOwner(key, id_node, ids)

		var version int64
		consistency_mutex.Lock()
		if STRONG {
			version = EncodeVersion(1, int64(VM))
		} else {
			version = EncodeVersion(time.Now().UnixMilli(), int64(VM))
		}
		consistency_mutex.Unlock()

		for r := 0; r < min(REPLICATION, len(ids)); r++ {
			node := id_node[ids[pos]]

			batches[node] = append(batches[node], StoreArgs{key, StoreValue{value, version, nil}})
	
			pos++
			pos %= len(ids)
		}
	}

	for node, batch := range batches {
		client, err := rpc.DialHTTP("tcp", node.IP+":4250")
	
		if err != nil {
			LogCommand(fmt.Sprintf("Dialing: %s", err.Error()), false)
			continue
		}

		var reply string
		client.Call("Node.StoreBulk", batch, &reply)

		client.Close()
	}

	return nil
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
	//mp3 commands
	case "put":
		if len(command_params_split) != 3 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		key := command_params_split[1]
		ret, err := PutKey(key, StoreValue{command_payload.Data, EncodeVersion(time.Now().UnixMilli(), int64(VM)), nil})

		if err != nil {
			reply.Result = ret
			reply.Error = true
		} else {
			reply.Result = ret
		}

		return err
	case "get":
		if len(command_params_split) != 3 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}

		key := command_params_split[1]
		r := GetKey(key)
		reply.Data = r.Value
		err := r.Error

		if err != nil {
			reply.Result = err.Error()
			reply.Error = true
		} else {
			timestamp, vm_num := DecodeVersion(r.Timestamp)
			reply.Result = fmt.Sprintf("FOUND: Version (Timestamp: %d, VM: %d)", timestamp, vm_num)
		}

		return err
	case "ls":
		if len(command_params_split) != 2 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		key := command_params_split[1]
		reply.Result = Ls(key)
	case "liststore":
		if len(command_params_split) != 1 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		reply.Result = ListStore()

	case "getfromreplica":
		if len(command_params_split) != 4 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}

		key := command_params_split[2]
		replica_vm := command_params_split[1]
		r := GetFromReplica(replica_vm, key)
		reply.Data = r.Value
		err := r.Error

		if err != nil {
			reply.Result = err.Error()
			reply.Error = true
		} else {
			timestamp, vm_num := DecodeVersion(r.Timestamp)
			reply.Result = fmt.Sprintf("FOUND: Version (Timestamp: %d, VM: %d)", timestamp, vm_num)
		}

		return err
	case "list_mem_ids":
		reply.Result = ListMemIds()

	case "consistency_mode":
		if len(command_params_split) != 2 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}
		mode := command_params_split[1]
		if mode == "strong" {
			consistency_mutex.Lock()
			if STRONG == false {
				STRONG = true

				consistency_mutex.Unlock()

				ConsistencyReset()
			} else {
				consistency_mutex.Unlock()
			}

			reply.Result = fmt.Sprintf("Node ID: <%s, %d, %d> Strong Consistency Enabled", node_id.IP, node_id.Port, node_id.Version)
		} else if mode == "eventual-noRR" {
			consistency_mutex.Lock()
			if STRONG == true || READ_REPAIR == true {
				STRONG = false
				READ_REPAIR = false

				consistency_mutex.Unlock()

				ConsistencyReset()

			} else {
				consistency_mutex.Unlock()
			}

			reply.Result = fmt.Sprintf("Node ID: <%s, %d, %d> Eventual Consistency Enabled Without Read Repair", node_id.IP, node_id.Port, node_id.Version)
		} else if mode == "eventual-RR" {
			consistency_mutex.Lock()
			if STRONG == true || READ_REPAIR == false {
				STRONG = false
				READ_REPAIR = true

				consistency_mutex.Unlock()

				ConsistencyReset()
			} else {
				consistency_mutex.Unlock()
			}

			reply.Result = fmt.Sprintf("Node ID: <%s, %d, %d> Eventual Consistency Enabled With Read Repair", node_id.IP, node_id.Port, node_id.Version)
		} else {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}

	case "display_consistency_mode":
		if len(command_params_split) != 1 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}

		consistency_mutex.Lock()
		if STRONG {
			reply.Result = "Strong Consistency Mode Enabled"
		} else if READ_REPAIR {
			reply.Result = fmt.Sprintf("Eventual-RR Consistency Mode Enabled: R = %d, W = %d", R, W)
		} else {
			reply.Result = fmt.Sprintf("Eventual-noRR Consistency Mode Enabled: R = %d, W = %d", R, W)
		}
		consistency_mutex.Unlock()

	case "set_R":
		if len(command_params_split) != 2 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}

		mode := command_params_split[1]
		r, err := strconv.Atoi(mode)
		if err != nil {
			LogCommand(reply.Result, false)
			return err
		}
		consistency_mutex.Lock()
		R = r
		reply.Result = fmt.Sprintf("R adjusted to %d", R)
		consistency_mutex.Unlock()

	case "set_W":
		if len(command_params_split) != 2 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}

		mode := command_params_split[1]
		w, err := strconv.Atoi(mode)
		if err != nil {
			LogCommand(reply.Result, false)
			return err
		}
		consistency_mutex.Lock()
		W = w
		reply.Result = fmt.Sprintf("W adjusted to %d", W)
		consistency_mutex.Unlock()
	
	case "preload":
		if len(command_params_split) != 4 {
			LogCommand(reply.Result, false)
			return fmt.Errorf("%s", reply.Result)
		}

		start, _ := strconv.Atoi(command_params_split[1])
		end, _ := strconv.Atoi(command_params_split[2])
		num_bytes, _ := strconv.Atoi(command_params_split[3])

		ExperimentPreload(start, end, num_bytes)

		reply.Result = "Preload completed successfully"

	default:
		LogCommand("Invalid command", false)
	}

	return nil
}

func main() {
	INTRODUCER, _ = strconv.ParseBool(os.Getenv("INTRODUCER"))
	VM, _ = strconv.Atoi(os.Getenv("VM"))
	start_time = time.Now().UnixMilli()

	// logging setup
	log_file_name := fmt.Sprintf("machine.%d.log", VM)

	f, err := os.OpenFile(log_file_name, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("Error opening file: %v", err)
	}
	defer f.Close()

	log.SetOutput(f)
	// end logging

	vm := fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", VM)

	membership_list = make(map[NodeId]MembershipValue)
	version_numbers = make(map[NodeId]NodeId)
	kv_store = make(map[string]int64)
	node_id = NodeId{vm, PORT, 0}

	if INTRODUCER {
		node_id.Version = 1
	}

	//start up the heartbeat receiver (server)
	wg.Add(1)
	go HeartbeatReceiver()

	//ask introducer to join network
	if LoadPersistentState() != nil {
		Join()
		err = StorePersistentState()
	}

	//start up the heartbeat sender (client)
	go HeatbeatSender()

	wg.Wait()
}
