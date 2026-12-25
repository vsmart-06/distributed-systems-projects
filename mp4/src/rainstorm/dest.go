package main

import (
	"fmt"
	"mp4/shared"
	"net/rpc"
	"strconv"
	"sync"
	"time"
)

const DKVS_NODE string = "fa26-cs425-6101.cs.illinois.edu:4250"
const MAX_SHARD_BYTES int = 1 << 20
const FLUSH_INTERVAL_MS = 100 * time.Millisecond

var dkvs_mutex sync.Mutex
var dkvs_client *rpc.Client

func DKVSCommand(command string, data []byte) ([]byte, error) {
	dkvs_mutex.Lock()
	if dkvs_client == nil {
		client, err := rpc.DialHTTP("tcp", DKVS_NODE)
		if err != nil {
			dkvs_mutex.Unlock()
			return nil, err
		}
		dkvs_client = client
	}
	client := dkvs_client
	dkvs_mutex.Unlock()

	var reply shared.ResultPayload

	err := client.Call("Node.ReceiveCommand", shared.CommandPayload{Command: command, Data: data}, &reply)
	if err != nil {
		if _, ok := err.(rpc.ServerError); !ok {
			dkvs_mutex.Lock()
			if dkvs_client == client {
				client.Close()
				dkvs_client = nil
			}
			dkvs_mutex.Unlock()
		}

		return nil, err
	}

	return reply.Data, nil
}

func PutKV(key string, data []byte) error {
	_, err := DKVSCommand("put "+key+" x", data)

	return err
}

func GetKV(key string) ([]byte, error) {
	return DKVSCommand("get "+key+" x", nil)
}

func IsNotFound(err error) bool {
	return err != nil && err.Error() == "NOT_FOUND"
}

type Train struct {
	prefix     string
	mutex      sync.Mutex
	pending    [][]byte
	done       chan struct{}
	next_batch int
}

func NewTrain(prefix string) *Train {
	return &Train{prefix: prefix, done: make(chan struct{}), next_batch: 1}
}

func BatchKey(prefix string, batch int) string {
	return fmt.Sprintf("%s-%d", prefix, batch)
}

func ReadTrain(prefix string) ([][]byte, error) {
	data, err := GetKV(prefix)
	if IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	committed, err := strconv.Atoi(string(data))
	if err != nil {
		return nil, err
	}

	batches := make([][]byte, 0, committed)
	for batch := 1; batch <= committed; batch++ {
		data, err := GetKV(BatchKey(prefix, batch))
		if err != nil {
			return nil, fmt.Errorf("Failed to read %s from DKVS: %s", BatchKey(prefix, batch), err.Error())
		}
		batches = append(batches, data)
	}

	return batches, nil
}

func (t *Train) Load() ([][]byte, error) {
	batches, err := ReadTrain(t.prefix)
	if err != nil {
		return nil, err
	}

	t.next_batch = len(batches) + 1

	return batches, nil
}

func (t *Train) Append(group []byte) chan struct{} {
	t.mutex.Lock()
	defer t.mutex.Unlock()

	t.pending = append(t.pending, group)

	return t.done
}

func (t *Train) Run() {
	for {
		time.Sleep(FLUSH_INTERVAL_MS)

		t.mutex.Lock()
		if len(t.pending) == 0 {
			t.mutex.Unlock()
			continue
		}

		groups := t.pending
		done := t.done
		t.pending = nil
		t.done = make(chan struct{})
		t.mutex.Unlock()

		for len(groups) > 0 {
			var batch []byte
			n := 0
			for n < len(groups) && (n == 0 || len(batch)+len(groups[n]) <= MAX_SHARD_BYTES) {
				batch = append(batch, groups[n]...)
				n++
			}

			t.Commit(batch)
			groups = groups[n:]
		}

		close(done)
	}
}

func (t *Train) Commit(batch []byte) {
	for {
		err := PutKV(BatchKey(t.prefix, t.next_batch), batch)
		if err == nil {
			err = PutKV(t.prefix, []byte(strconv.Itoa(t.next_batch)))
		}

		if err == nil {
			t.next_batch++
			return
		}

		LogCommand(fmt.Sprintf("Committing %s to DKVS, retrying: %s", BatchKey(t.prefix, t.next_batch), err.Error()), false)
		time.Sleep(RETRY_INTERVAL_NS)
	}
}
