package main

import (
	"crypto/sha1"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"math"
	"math/rand"
	"net/rpc"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"
)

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

var consistency_mutex sync.Mutex

var kv_store map[string]int64

const RING_M = 10
const REPLICATION = 3

var R int = 2
var W int = 2
var READ_REPAIR bool = false
var STRONG bool = false

const REPO_ROOT string = "/fa26_cs425_.group-mp_.team-61/mp4"

func EncodeVersion(timestamp int64, vm_num int64) int64 {
	return timestamp*100 + vm_num
}

func DecodeVersion(encoded int64) (int64, int64) {
	return encoded / 100, encoded % 100
}

func LoadPersistentState() error {
	home, _ := os.UserHomeDir()
	repo_root := home + REPO_ROOT
	file, err := os.Open(repo_root + "/src/dkvs/data/persistent_state.gob")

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
	file, err := os.Create(repo_root + "/src/dkvs/data/persistent_state.gob")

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
	file, err := os.Create(repo_root + "/src/dkvs/data/" + filename)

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
	data, err := os.ReadFile(repo_root + "/src/dkvs/data/" + filename)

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
