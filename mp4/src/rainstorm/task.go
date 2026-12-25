package main

import (
	"bufio"
	"crypto/sha1"
	"encoding/binary"
	"fmt"
	"io"
	"net/rpc"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Task int64

type Tuple struct {
	Id    string
	Key   string
	Value string
}

type StartArgs struct {
	Args      ExecutableArgs
	NextTasks []NodeId
	File      string
	InputRate int64
	Once      bool
}

type DuplicateReport struct {
	Id   string
	VM   int
	Task int
}

var stdin io.WriteCloser
var stdout io.ReadCloser
var operator_out *bufio.Reader
var operator_mutex sync.Mutex

var io_file string

var tasks_mutex sync.Mutex
var next_tasks []NodeId

var clients_mutex sync.Mutex
var clients map[NodeId]*rpc.Client = make(map[NodeId]*rpc.Client)

const RETRY_INTERVAL_NS = 100 * time.Millisecond
const FORWARD_TIMEOUT_NS = time.Second
const LEADER_NODE string = "fa26-cs425-6101.cs.illinois.edu"

var ready_mutex sync.Mutex
var ready bool = false

var train *Train
var is_dest bool = false

var once_mutex sync.Mutex
var processed map[string]bool = make(map[string]bool)
var in_flight map[string]bool = make(map[string]bool)
var pending_acks map[string]Tuple = make(map[string]Tuple)

var autoscale_mutex sync.Mutex
var rate_processed int = 0
var last_poll int64

const REPO_ROOT string = "/fa26_cs425_.group-mp_.team-61/mp4"

func (f *Task) StartOperator(args StartArgs, reply *int) error {
	io_file = args.File
	ONCE = args.Once

	home, _ := os.UserHomeDir()
	file_name := home + REPO_ROOT + "/operators/executables/" + args.Args.Executable
	_, err := os.Stat(file_name)

	if err != nil {
		LogCommand(err.Error(), true)
		return err
	}

	cmd := fmt.Sprintf("%s %s", file_name, strings.Join(args.Args.Args, " "))
	go_cmd := exec.Command("bash", "-c", cmd)

	stdin, err = go_cmd.StdinPipe()
	if err != nil {
		LogCommand(err.Error(), true)
		return err
	}

	stdout, err = go_cmd.StdoutPipe()
	if err != nil {
		LogCommand(err.Error(), true)
		return err
	}
	operator_out = bufio.NewReader(stdout)

	err = go_cmd.Start()
	if err != nil {
		LogCommand(err.Error(), false)
		return err
	}

	tasks_mutex.Lock()
	next_tasks = args.NextTasks
	tasks_mutex.Unlock()

	is_dest = len(args.NextTasks) == 0

	if is_dest {
		train = NewTrain(fmt.Sprintf("%s-%d", io_file, TASK))
	} else if ONCE {
		train = NewTrain(fmt.Sprintf("log-%d-%d", RUN, TASK))
	}

	if train != nil {
		batches, err := train.Load()
		if err != nil {
			LogCommand("Loading state from DKVS: "+err.Error(), false)
			return err
		}

		if ONCE {
			ReplayLog(batches)
		}

		go train.Run()
	}

	once_mutex.Lock()
	resend := make([]Tuple, 0, len(pending_acks))
	for _, tuple := range pending_acks {
		resend = append(resend, tuple)
	}
	once_mutex.Unlock()

	for _, tuple := range resend {
		go ForwardTuple(tuple)
	}

	ready_mutex.Lock()
	ready = true
	ready_mutex.Unlock()

	*reply = os.Getpid()

	return nil
}

func ReplayLog(batches [][]byte) {
	acked := make(map[string]bool)

	once_mutex.Lock()
	for _, batch := range batches {
		for _, line := range strings.Split(string(batch), "\n") {
			if line == "" {
				continue
			}

			if is_dest {
				in_id, _, _ := strings.Cut(line, "\t")
				processed[in_id] = true
				continue
			}

			kind, rest, _ := strings.Cut(line, " ")
			switch kind {
			case "P":
				in_id, _, _ := strings.Cut(rest, " ")
				processed[in_id] = true
			case "O":
				out_id, encoded, _ := strings.Cut(rest, "\t")
				pending_acks[out_id] = DecodeTuple(encoded+"\n", out_id)
			case "A":
				acked[rest] = true
			}
		}
	}

	for out_id := range acked {
		delete(pending_acks, out_id)
	}

	num_processed := len(processed)
	num_pending := len(pending_acks)
	once_mutex.Unlock()

	LogCommand(fmt.Sprintf("Replayed %d log batches: %d tuples processed, %d outputs to resend", len(batches), num_processed, num_pending), false)
}

func (f *Task) ModifyNext(next_stage []NodeId, reply *string) error {
	tasks_mutex.Lock()
	next_tasks = next_stage
	tasks_mutex.Unlock()

	*reply = "Changed next tasks successfully"

	return nil
}

func EncodeTuple(tuple Tuple) string {
	return tuple.Key + "\t" + tuple.Value + "\n"
}

func DecodeTuple(tuple string, id string) Tuple {
	split := strings.Split(tuple, "\t")

	return Tuple{id, split[0], split[1][:len(split[1])-1]}
}

func PartitionTarget(key string, num_tasks int) uint64 {
	id := sha1.Sum([]byte(key))
	index := binary.BigEndian.Uint64(id[:]) % uint64(num_tasks)

	return index
}

func GetClient(node NodeId) (*rpc.Client, error) {
	clients_mutex.Lock()
	client, ok := clients[node]
	clients_mutex.Unlock()

	if ok {
		return client, nil
	}

	client, err := rpc.DialHTTP("tcp", node.IP+":"+strconv.Itoa(node.Port))
	if err != nil {
		return nil, err
	}

	clients_mutex.Lock()
	defer clients_mutex.Unlock()

	if existing, ok := clients[node]; ok {
		client.Close()
		return existing, nil
	}

	clients[node] = client

	return client, nil
}

func DropClient(node NodeId, client *rpc.Client) {
	clients_mutex.Lock()
	defer clients_mutex.Unlock()

	if cached, ok := clients[node]; ok && cached == client {
		cached.Close()
		delete(clients, node)
	}
}

func ForwardTuple(tuple Tuple) bool {
	for {
		var next_task NodeId
		tasks_mutex.Lock()
		next_task = next_tasks[PartitionTarget(tuple.Key, len(next_tasks))]
		tasks_mutex.Unlock()

		client, err := GetClient(next_task)
		if err != nil {
			time.Sleep(RETRY_INTERVAL_NS)
			continue
		}

		var reply bool

		call := client.Go("Task.ProcessTuple", tuple, &reply, make(chan *rpc.Call, 1))

		select {
		case <-call.Done:
			if call.Error != nil {
				DropClient(next_task, client)
				time.Sleep(RETRY_INTERVAL_NS)
				continue
			}
		case <-time.After(FORWARD_TIMEOUT_NS):
			time.Sleep(RETRY_INTERVAL_NS)
			continue
		}

		if !reply {
			time.Sleep(RETRY_INTERVAL_NS)
			continue
		}

		if ONCE && train != nil && !is_dest {
			once_mutex.Lock()
			delete(pending_acks, tuple.Id)
			once_mutex.Unlock()

			train.Append([]byte("A " + tuple.Id + "\n"))
		}

		return true
	}
}

func ReportDuplicate(id string) {
	client, err := GetClient(NodeId{LEADER_NODE, PORT - 1, 0})
	if err != nil {
		LogCommand("Reporting duplicate to leader: "+err.Error(), false)
		return
	}

	var reply bool
	err = client.Call("Node.ReportDuplicate", DuplicateReport{id, VM, TASK}, &reply)
	if err != nil {
		LogCommand("Reporting duplicate to leader: "+err.Error(), false)
	}
}

func RunOperator(input Tuple) ([]Tuple, error) {
	operator_mutex.Lock()
	defer operator_mutex.Unlock()

	_, err := io.WriteString(stdin, EncodeTuple(input))
	if err != nil {
		return nil, fmt.Errorf("Writing to operator: %s", err.Error())
	}

	var outputs []Tuple

	for {
		line, err := operator_out.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("Reading from operator: %s", err.Error())
		}

		if line == "\n" {
			return outputs, nil
		}

		outputs = append(outputs, DecodeTuple(line, fmt.Sprintf("%s-%d", input.Id, len(outputs)+1)))
	}
}

func (f *Task) ProcessTuple(input Tuple, reply *bool) error {
	*reply = false

	ready_mutex.Lock()
	started := ready
	ready_mutex.Unlock()

	if !started {
		return nil
	}

	if ONCE {
		once_mutex.Lock()
		if processed[input.Id] {
			once_mutex.Unlock()

			LogCommand(fmt.Sprintf("Rejected duplicate tuple %s", input.Id), false)
			go ReportDuplicate(input.Id)

			*reply = true
			return nil
		}

		if in_flight[input.Id] {
			once_mutex.Unlock()
			return nil
		}

		in_flight[input.Id] = true
		once_mutex.Unlock()
	}

	autoscale_mutex.Lock()
	rate_processed++
	if last_poll == 0 {
		last_poll = time.Now().UnixNano()
	}
	autoscale_mutex.Unlock()

	outputs, err := RunOperator(input)
	if err != nil {
		once_mutex.Lock()
		delete(in_flight, input.Id)
		once_mutex.Unlock()

		LogCommand(err.Error(), false)
		return err
	}

	var group []byte
	if is_dest {
		for _, output := range outputs {
			group = append(group, (input.Id + "\t" + EncodeTuple(output))...)
		}
	} else if ONCE {
		group = fmt.Appendf(nil, "P %s %d\n", input.Id, len(outputs))
		for _, output := range outputs {
			group = append(group, ("O " + output.Id + "\t" + EncodeTuple(output))...)
		}
	}

	if len(group) > 0 {
		<-train.Append(group)
	}

	for _, output := range outputs {
		LogCommand(fmt.Sprintf("Output tuple %s: %s", output.Id, EncodeTuple(output)), false)
	}

	if ONCE {
		once_mutex.Lock()
		processed[input.Id] = true
		delete(in_flight, input.Id)
		if !is_dest {
			for _, output := range outputs {
				pending_acks[output.Id] = output
			}
		}
		once_mutex.Unlock()
	}

	if !is_dest {
		for _, output := range outputs {
			go ForwardTuple(output)
		}
	}

	*reply = true

	return nil
}

func (f *Task) StartSource(args StartArgs, reply *int) error {
	tasks_mutex.Lock()
	next_tasks = args.NextTasks
	tasks_mutex.Unlock()

	//start taking in data
	home, _ := os.UserHomeDir()
	file_name := home + REPO_ROOT + "/data/" + args.File
	_, err := os.Stat(file_name)
	if err != nil {
		LogCommand(err.Error(), true)
		return err
	}
	file, err := os.Open(file_name)
	if err != nil {
		LogCommand(err.Error(), true)
		return err
	}

	go StreamSource(file, args.InputRate)

	*reply = os.Getpid()

	return nil
}

func StreamSource(file *os.File, input_rate int64) {
	defer file.Close()

	reader := bufio.NewScanner(file)

	start := time.Now().UnixNano()
	line := 1
	for reader.Scan() {
		record := reader.Text()
		if reader.Err() == io.EOF {
			break
		}
		if reader.Err() != nil {
			//didn't process, try again
			LogCommand(reader.Err().Error(), true)
			continue
		}

		//delay based on input rate
		if input_rate > 0 {
			delay := time.Duration(start + int64(line)*int64(time.Second)/input_rate - time.Now().UnixNano())
			if delay > 0 {
				time.Sleep(delay)
			}
		}

		autoscale_mutex.Lock()
		rate_processed++
		if last_poll == 0 {
			last_poll = time.Now().UnixNano()
		}
		autoscale_mutex.Unlock()

		go ForwardTuple(Tuple{strconv.Itoa(line), strconv.Itoa(line), record})
		line += 1
	}

	LogCommand(fmt.Sprintf("Source finished reading %d lines", line-1), false)
}

func (f *Task) PollRate(args bool, reply *float64) error {
	received := time.Now().UnixNano()

	autoscale_mutex.Lock()
	*reply = float64(rate_processed) * 1e9 / float64(received-last_poll)
	rate_processed = 0
	last_poll = received
	autoscale_mutex.Unlock()

	return nil
}
