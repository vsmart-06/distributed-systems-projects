// Created using Claude Opus 5.5
package main

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"math"
	"mp3/shared"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Shared fixtures and helpers
// ---------------------------------------------------------------------------

const defaultResult = "Command Received but not executed (either failure or invalid command)"

var selfID = NodeId{"self.test", PORT, 1}

// deadNode1/2 are loopback addresses with nothing listening on PORT, so any
// dial fails fast with "connection refused" (Linux). No test needs a live peer.
var (
	deadNode1 = NodeId{"127.0.0.2", PORT, 1}
	deadNode2 = NodeId{"127.0.0.3", PORT, 1}
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard) // LogCommand writes to the log package; keep test output clean
	os.Exit(m.Run())
}

// resetGlobals puts every package-level variable into a known state.
func resetGlobals(t *testing.T) {
	t.Helper()
	membership_list = make(map[NodeId]MembershipValue)
	version_numbers = make(map[NodeId]NodeId)
	kv_store = make(map[string]int64)
	suspect_list = nil
	heartbeat_counter = 0
	node_id = selfID
	INTRODUCER = false
	VM = 7
	SUSPICION_ENABLED = true
	SUSPICION_INTERVAL_MS = math.MaxInt64
	DROP_PERCENT = 0
	R, W = 2, 2
	READ_REPAIR = false
	STRONG = false
	start_time = time.Now().UnixMilli()
}

// nowMs matches the clock the code under test uses for membership timestamps.
func nowMs() int64 { return time.Now().UnixMilli() - start_time }

// setupHome points $HOME at a temp dir so REPO_ROOT/src/data lives there.
// Returns the data directory path.
func setupHome(t *testing.T, withDataDir bool) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	dir := filepath.Join(home, REPO_ROOT, "src", "data")
	if withDataDir {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatalf("setup: %v", err)
		}
	}
	return dir
}

// requireDistinctRing skips the test if two hosts hash to the same ring slot,
// since IdNodeMapping would collapse them and expectations would be wrong.
func requireDistinctRing(t *testing.T, hosts ...string) {
	t.Helper()
	seen := map[uint64]string{}
	for _, h := range hosts {
		p := RingPosition(h)
		if other, ok := seen[p]; ok {
			t.Skipf("%s and %s collide at ring position %d", h, other, p)
		}
		seen[p] = h
	}
}

// runWithTimeout fails the test instead of hanging the whole suite if fn blocks.
// fn must not call t methods; assert after it returns.
func runWithTimeout(t *testing.T, d time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("timed out after %v (likely blocked on a channel)", d)
	}
}

func vmHosts(n int) []string {
	hosts := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		hosts = append(hosts, fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", i))
	}
	return hosts
}

func sortByRing(hosts []string) []string {
	sorted := slices.Clone(hosts)
	slices.SortFunc(sorted, func(a, b string) int {
		return cmp.Compare(RingPosition(a), RingPosition(b))
	})
	return sorted
}

// expectedReplicas is the spec for replica placement: the first node clockwise
// at or after the key's ring position (wrapping), then its successors, up to REPLICATION.
func expectedReplicas(key string, hosts []string) []string {
	sorted := sortByRing(hosts)
	kp := RingPosition(key)
	start := 0
	for i, h := range sorted {
		if RingPosition(h) >= kp {
			start = i
			break
		}
	}
	n := min(REPLICATION, len(sorted))
	out := make([]string, 0, n)
	for i := range n {
		out = append(out, sorted[(start+i)%len(sorted)])
	}
	return out
}

// cliPayload builds the payload the way run_cmd.go's ReadData does: Data holds
// the local file's bytes only for a 3-part "put", and is an empty slice otherwise.
func cliPayload(command string, fileBytes []byte) shared.CommandPayload {
	payload := shared.CommandPayload{Command: command, Data: []byte{}}
	parts := strings.Split(command, " ")
	if len(parts) == 3 && parts[0] == "put" && fileBytes != nil {
		payload.Data = fileBytes
	}
	return payload
}

// callCommand delivers a command to this node exactly as run_cmd.go's
// SendCommand would over RPC.
func callCommand(cmd string, fileBytes []byte) (shared.ResultPayload, error) {
	var reply shared.ResultPayload
	err := new(Node).ReceiveCommand(cliPayload(cmd, fileBytes), &reply)
	return reply, err
}

// localFileArg returns the CLI-side filename run_cmd.go's WriteData would write
// reply.Data to, or "" if it would not write at all.
func localFileArg(cmd string) string {
	parts := strings.Split(cmd, " ")
	switch {
	case len(parts) == 3 && parts[0] == "get":
		return parts[2]
	case len(parts) == 4 && parts[0] == "getfromreplica":
		return parts[3]
	}
	return ""
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

func TestEncodeDecodeVersion(t *testing.T) {
	tests := []struct {
		name   string
		ts, vm int64
	}{
		{"zero", 0, 0},
		{"real unix millis", 1762500000000, 5},
		{"two digit vm", 123, 10},
		{"max two digit vm", 42, 99},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotTS, gotVM := DecodeVersion(EncodeVersion(tc.ts, tc.vm))
			if gotTS != tc.ts || gotVM != tc.vm {
				t.Errorf("round trip (%d, %d) -> (%d, %d)", tc.ts, tc.vm, gotTS, gotVM)
			}
		})
	}
}

func TestEncodeVersionOrdering(t *testing.T) {
	if !(EncodeVersion(101, 1) > EncodeVersion(100, 99)) {
		t.Error("a later timestamp should beat a higher VM number")
	}
	if !(EncodeVersion(100, 2) > EncodeVersion(100, 1)) {
		t.Error("equal timestamps should be tie-broken by VM number")
	}
}

func TestRingPosition(t *testing.T) {
	ringSize := uint64(1) << RING_M

	t.Run("deterministic", func(t *testing.T) {
		if RingPosition("abc") != RingPosition("abc") {
			t.Error("same key gave different positions")
		}
	})

	t.Run("within ring bounds", func(t *testing.T) {
		for i := range 2000 {
			k := fmt.Sprintf("key-%d", i)
			if p := RingPosition(k); p >= ringSize {
				t.Fatalf("RingPosition(%q) = %d, want < %d", k, p, ringSize)
			}
		}
	})

	t.Run("spreads keys across ring", func(t *testing.T) {
		distinct := map[uint64]bool{}
		for i := range 1000 {
			distinct[RingPosition(fmt.Sprintf("file-%d.txt", i))] = true
		}
		// 1000 random keys into 1024 slots should hit roughly 630 distinct slots
		if len(distinct) < 500 {
			t.Errorf("only %d distinct positions for 1000 keys", len(distinct))
		}
	})
}

func TestIsDropped(t *testing.T) {
	resetGlobals(t)
	const n = 10000
	count := func() int {
		c := 0
		for range n {
			if IsDropped() {
				c++
			}
		}
		return c
	}

	DROP_PERCENT = 0
	if c := count(); c != 0 {
		t.Errorf("0%% drop rate dropped %d/%d", c, n)
	}

	DROP_PERCENT = 100
	if c := count(); c != n {
		t.Errorf("100%% drop rate dropped only %d/%d", c, n)
	}

	DROP_PERCENT = 50
	if c := count(); c < 4000 || c > 6000 {
		t.Errorf("50%% drop rate dropped %d/%d, want roughly half", c, n)
	}
}

func TestLogCommandNonFatal(t *testing.T) {
	resetGlobals(t)
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(io.Discard) })

	LogCommand("hello test", false)

	out := buf.String()
	if !strings.Contains(out, "hello test") {
		t.Errorf("log output %q missing message", out)
	}
	if !strings.Contains(out, "Local Time: ") {
		t.Errorf("log output %q missing local time prefix", out)
	}
}

// ---------------------------------------------------------------------------
// File persistence
// ---------------------------------------------------------------------------

func TestWriteReadBytes(t *testing.T) {
	tests := []struct {
		name   string
		writes [][]byte
		want   []byte
	}{
		{"single write", [][]byte{[]byte("hello")}, []byte("hello")},
		{"empty contents", [][]byte{{}}, []byte{}},
		{"binary with zero bytes", [][]byte{{0, 1, 0, 255}}, []byte{0, 1, 0, 255}},
		{"overwrite with shorter", [][]byte{[]byte("much longer old contents"), []byte("new")}, []byte("new")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			dir := setupHome(t, true)

			for _, w := range tc.writes {
				if err := WriteBytes("file.txt", w); err != nil {
					t.Fatalf("WriteBytes: %v", err)
				}
			}

			got, err := ReadBytes("file.txt")
			if err != nil {
				t.Fatalf("ReadBytes: %v", err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Errorf("ReadBytes = %q, want %q", got, tc.want)
			}

			// Confirms the file landed in REPO_ROOT/src/data under $HOME
			onDisk, err := os.ReadFile(filepath.Join(dir, "file.txt"))
			if err != nil {
				t.Fatalf("file not in data dir: %v", err)
			}
			if !bytes.Equal(onDisk, tc.want) {
				t.Errorf("on disk = %q, want %q", onDisk, tc.want)
			}
		})
	}
}

func TestReadBytesMissingFile(t *testing.T) {
	resetGlobals(t)
	setupHome(t, true)

	got, err := ReadBytes("nope.txt")
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
	if len(got) != 0 {
		t.Errorf("data = %q, want empty", got)
	}
}

func TestWriteBytesNoDataDir(t *testing.T) {
	resetGlobals(t)
	setupHome(t, false)

	if err := WriteBytes("f.txt", []byte("x")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
}

func TestStoreLoadKV(t *testing.T) {
	tests := []struct {
		name string
		kv   map[string]int64
	}{
		{"empty store", map[string]int64{}},
		{"several keys", map[string]int64{"a": 1, "b.txt": EncodeVersion(1762500000000, 3), "c": 42}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			dir := setupHome(t, true)

			kv_store = maps.Clone(tc.kv)
			if err := StorePersistentState(); err != nil {
				t.Fatalf("StoreKV: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "persistent_state.gob")); err != nil {
				t.Fatalf("persistent_state.gob not created: %v", err)
			}

			kv_store = map[string]int64{"stale": 99}
			if err := LoadPersistentState(); err != nil {
				t.Fatalf("LoadKV: %v", err)
			}
			if !maps.Equal(kv_store, tc.kv) {
				t.Errorf("kv_store = %v, want %v", kv_store, tc.kv)
			}
		})
	}
}

func TestStoreKVOverwritesPrevious(t *testing.T) {
	resetGlobals(t)
	setupHome(t, true)

	kv_store = map[string]int64{"a": 1, "b": 2, "c": 3}
	if err := StorePersistentState(); err != nil {
		t.Fatalf("StoreKV: %v", err)
	}
	kv_store = map[string]int64{"x": 9}
	if err := StorePersistentState(); err != nil {
		t.Fatalf("StoreKV: %v", err)
	}

	kv_store = map[string]int64{}
	if err := LoadPersistentState(); err != nil {
		t.Fatalf("LoadKV: %v", err)
	}
	if want := map[string]int64{"x": 9}; !maps.Equal(kv_store, want) {
		t.Errorf("kv_store = %v, want %v", kv_store, want)
	}
}

func TestLoadKVMissingFile(t *testing.T) {
	resetGlobals(t)
	setupHome(t, true)
	kv_store = map[string]int64{"keep": 1}

	if err := LoadPersistentState(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
	if want := map[string]int64{"keep": 1}; !maps.Equal(kv_store, want) {
		t.Errorf("kv_store changed on failed load: %v", kv_store)
	}
}

func TestLoadKVCorruptFile(t *testing.T) {
	resetGlobals(t)
	dir := setupHome(t, true)
	if err := os.WriteFile(filepath.Join(dir, "persistent_state.gob"), []byte("not gob data"), 0644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	kv_store = map[string]int64{"keep": 1}

	if err := LoadPersistentState(); err == nil {
		t.Fatal("expected decode error, got nil")
	}
	if want := map[string]int64{"keep": 1}; !maps.Equal(kv_store, want) {
		t.Errorf("kv_store changed on failed load: %v", kv_store)
	}
}

func TestStoreKVNoDataDir(t *testing.T) {
	resetGlobals(t)
	setupHome(t, false)

	if err := StorePersistentState(); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
	}
}

func TestPersistentStateSettings(t *testing.T) {
	tests := []struct {
		name               string
		r, w               int
		strong, readRepair bool
	}{
		{"defaults", 2, 2, false, false},
		{"eventual with read repair", 3, 1, false, true},
		{"strong", 5, 5, true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			setupHome(t, true)
			kv_store = map[string]int64{"a": 1}
			R, W, STRONG, READ_REPAIR = tc.r, tc.w, tc.strong, tc.readRepair
			if err := StorePersistentState(); err != nil {
				t.Fatalf("StorePersistentState: %v", err)
			}

			kv_store = map[string]int64{}
			R, W, STRONG, READ_REPAIR = 0, 0, !tc.strong, !tc.readRepair
			if err := LoadPersistentState(); err != nil {
				t.Fatalf("LoadPersistentState: %v", err)
			}

			if R != tc.r || W != tc.w || STRONG != tc.strong || READ_REPAIR != tc.readRepair {
				t.Errorf("loaded (R=%d, W=%d, STRONG=%v, READ_REPAIR=%v), want (%d, %d, %v, %v)",
					R, W, STRONG, READ_REPAIR, tc.r, tc.w, tc.strong, tc.readRepair)
			}
			if want := map[string]int64{"a": 1}; !maps.Equal(kv_store, want) {
				t.Errorf("kv_store = %v, want %v", kv_store, want)
			}
		})
	}
}

func TestLoadPersistentStateNilStore(t *testing.T) {
	resetGlobals(t)
	setupHome(t, true)
	kv_store = nil
	if err := StorePersistentState(); err != nil {
		t.Fatalf("StorePersistentState: %v", err)
	}

	kv_store = map[string]int64{"stale": 1}
	if err := LoadPersistentState(); err != nil {
		t.Fatalf("LoadPersistentState: %v", err)
	}
	if kv_store == nil || len(kv_store) != 0 {
		t.Errorf("kv_store = %v, want a non-nil empty map", kv_store)
	}
}

func TestConsistencyReset(t *testing.T) {
	resetGlobals(t)
	setupHome(t, true)
	kv_store = map[string]int64{"a": 1, "b": 2}
	if err := StorePersistentState(); err != nil {
		t.Fatalf("setup: %v", err)
	}

	if err := ConsistencyReset(); err != nil {
		t.Fatalf("ConsistencyReset: %v", err)
	}
	if len(kv_store) != 0 {
		t.Errorf("in-memory store not cleared: %v", kv_store)
	}

	kv_store = map[string]int64{"x": 1}
	if err := LoadPersistentState(); err != nil {
		t.Fatalf("LoadKV: %v", err)
	}
	if len(kv_store) != 0 {
		t.Errorf("persisted store not cleared: %v", kv_store)
	}
}

func TestConsistencyResetNoDataDir(t *testing.T) {
	resetGlobals(t)
	setupHome(t, false)
	kv_store = map[string]int64{"a": 1}

	if err := ConsistencyReset(); err == nil {
		t.Error("expected persistence error, got nil")
	}
	if len(kv_store) != 0 {
		t.Errorf("in-memory store not cleared: %v", kv_store)
	}
}

// ---------------------------------------------------------------------------
// RPC handlers called directly (no network)
// ---------------------------------------------------------------------------

func TestStoreKey(t *testing.T) {
	const key = "k.txt"
	const success = key + " written successfully"
	const rejected = "Newer version of file exists for " + key
	const duplicate = "Already contains same timestamp version for key " + key

	tests := []struct {
		name         string
		existingTS   int64 // 0 means the key is not stored yet
		existingData string
		incomingTS   int64
		incomingData string
		wantReply    string
		wantTS       int64
		wantData     string
	}{
		{"new key is stored", 0, "", 100, "v1", success, 100, "v1"},
		{"newer version overwrites", 100, "old", 200, "new", success, 200, "new"},
		{"older version rejected", 200, "new", 100, "old", rejected, 200, "new"},
		// Same version is a no-op success (no error), so retries and read repair still ack
		{"equal version is a no-op", 200, "orig", 200, "dupe", duplicate, 200, "orig"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			dir := setupHome(t, true)
			if tc.existingTS != 0 {
				kv_store[key] = tc.existingTS
				if err := os.WriteFile(filepath.Join(dir, key), []byte(tc.existingData), 0644); err != nil {
					t.Fatalf("setup: %v", err)
				}
			}

			var reply string
			args := StoreArgs{key, StoreValue{[]byte(tc.incomingData), tc.incomingTS, nil}}
			err := new(Node).StoreKey(args, &reply)
			if tc.wantReply == rejected {
				// Stale writes are now reported as an RPC error so GoStore counts them as a failed ack
				if err == nil || err.Error() != rejected {
					t.Fatalf("err = %v, want %q", err, rejected)
				}
			} else if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}

			if reply != tc.wantReply {
				t.Errorf("reply = %q, want %q", reply, tc.wantReply)
			}
			if kv_store[key] != tc.wantTS {
				t.Errorf("kv_store[%q] = %d, want %d", key, kv_store[key], tc.wantTS)
			}
			got, err := os.ReadFile(filepath.Join(dir, key))
			if err != nil {
				t.Fatalf("read stored file: %v", err)
			}
			if string(got) != tc.wantData {
				t.Errorf("file = %q, want %q", got, tc.wantData)
			}

			// Accepted writes must also persist the version map
			if tc.wantReply == success {
				kv_store = map[string]int64{}
				if err := LoadPersistentState(); err != nil {
					t.Fatalf("LoadKV: %v", err)
				}
				if kv_store[key] != tc.wantTS {
					t.Errorf("persisted version = %d, want %d", kv_store[key], tc.wantTS)
				}
			}
		})
	}
}

func TestStoreKeyDropped(t *testing.T) {
	resetGlobals(t)
	dir := setupHome(t, true)
	DROP_PERCENT = 100

	var reply string
	err := new(Node).StoreKey(StoreArgs{"k", StoreValue{[]byte("v"), 100, nil}}, &reply)
	if err == nil || err.Error() != "Message was dropped" {
		t.Fatalf("err = %v, want \"Message was dropped\"", err)
	}
	if _, ok := kv_store["k"]; ok {
		t.Error("dropped message updated kv_store")
	}
	if _, statErr := os.Stat(filepath.Join(dir, "k")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("dropped message wrote a file (stat err=%v)", statErr)
	}
}

func TestStoreKeyWriteFailure(t *testing.T) {
	resetGlobals(t)
	setupHome(t, false)

	var reply string
	err := new(Node).StoreKey(StoreArgs{"k", StoreValue{[]byte("v"), 100, nil}}, &reply)
	if err == nil {
		t.Fatal("expected error when data dir is missing")
	}
	if !strings.HasPrefix(reply, "Writing error: ") {
		t.Errorf("reply = %q, want prefix %q", reply, "Writing error: ")
	}
}

func TestFetchKey(t *testing.T) {
	t.Run("present key returns data and version", func(t *testing.T) {
		resetGlobals(t)
		dir := setupHome(t, true)
		kv_store["k"] = 500
		if err := os.WriteFile(filepath.Join(dir, "k"), []byte("data"), 0644); err != nil {
			t.Fatalf("setup: %v", err)
		}

		var reply StoreValue
		if err := new(Node).FetchKey("k", &reply); err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if string(reply.Value) != "data" || reply.Timestamp != 500 || reply.Error != nil {
			t.Errorf("reply = {%q, %d, %v}, want {\"data\", 500, nil}", reply.Value, reply.Timestamp, reply.Error)
		}
	})

	t.Run("unknown key", func(t *testing.T) {
		resetGlobals(t)
		setupHome(t, true)

		var reply StoreValue
		err := new(Node).FetchKey("missing", &reply)
		// GoFetch matches this exact string to tell "not found" apart from a failure
		if err == nil || err.Error() != "NOT_FOUND" {
			t.Fatalf("err = %v, want \"NOT_FOUND\"", err)
		}
	})

	t.Run("key in store but file missing", func(t *testing.T) {
		resetGlobals(t)
		setupHome(t, true)
		kv_store["ghost"] = 100

		var reply StoreValue
		if err := new(Node).FetchKey("ghost", &reply); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("err = %v, want %v", err, fs.ErrNotExist)
		}
	})

	t.Run("dropped", func(t *testing.T) {
		resetGlobals(t)
		setupHome(t, true)
		DROP_PERCENT = 100

		var reply StoreValue
		err := new(Node).FetchKey("k", &reply)
		if err == nil || err.Error() != "Message was dropped" {
			t.Fatalf("err = %v, want \"Message was dropped\"", err)
		}
	})
}

// ---------------------------------------------------------------------------
// Membership: ProcessHeartbeat
// ---------------------------------------------------------------------------

func TestProcessHeartbeat(t *testing.T) {
	const oldTS int64 = -500         // initial local timestamp
	const remoteTS int64 = 123456789 // sender's timestamp, must never be copied
	a := NodeId{"a.test", PORT, 1}
	b := NodeId{"b.test", PORT, 1}
	s := NodeId{"sender.test", PORT, 1}

	type want struct {
		hb        int
		status    NodeStatus
		refreshed bool // timestamp reset to local time
	}

	tests := []struct {
		name         string
		initial      map[NodeId]MembershipValue
		sender       NodeId
		received     map[NodeId]MembershipValue
		want         map[NodeId]want
		wantAbsent   []NodeId
		wantSuspects []NodeId
	}{
		{
			name:     "unknown alive node is added",
			sender:   a,
			received: map[NodeId]MembershipValue{a: {3, remoteTS, Alive}},
			want:     map[NodeId]want{a: {3, Alive, true}},
		},
		{
			name:     "gossip about a third node is added",
			sender:   a,
			received: map[NodeId]MembershipValue{a: {1, remoteTS, Alive}, b: {4, remoteTS, Alive}},
			want:     map[NodeId]want{a: {1, Alive, true}, b: {4, Alive, true}},
		},
		{
			name:       "unknown left node is not added",
			sender:     a,
			received:   map[NodeId]MembershipValue{a: {1, remoteTS, Alive}, b: {4, remoteTS, Left}},
			want:       map[NodeId]want{a: {1, Alive, true}},
			wantAbsent: []NodeId{b},
		},
		{
			name:     "higher heartbeat refreshes entry",
			initial:  map[NodeId]MembershipValue{a: {2, oldTS, Alive}},
			sender:   a,
			received: map[NodeId]MembershipValue{a: {5, remoteTS, Alive}},
			want:     map[NodeId]want{a: {5, Alive, true}},
		},
		{
			name:     "lower heartbeat is ignored",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Alive}},
			sender:   a,
			received: map[NodeId]MembershipValue{a: {2, remoteTS, Alive}},
			want:     map[NodeId]want{a: {5, Alive, false}},
		},
		{
			name:     "equal heartbeat alive is ignored",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Alive}},
			sender:   a,
			received: map[NodeId]MembershipValue{a: {5, remoteTS, Alive}},
			want:     map[NodeId]want{a: {5, Alive, false}},
		},
		{
			name:         "equal heartbeat suspect is adopted",
			initial:      map[NodeId]MembershipValue{a: {5, oldTS, Alive}},
			sender:       b,
			received:     map[NodeId]MembershipValue{a: {5, remoteTS, Suspect}},
			want:         map[NodeId]want{a: {5, Suspect, true}},
			wantSuspects: []NodeId{a},
		},
		{
			name:     "equal heartbeat alive does not clear suspect",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Suspect}},
			sender:   b,
			received: map[NodeId]MembershipValue{a: {5, remoteTS, Alive}},
			want:     map[NodeId]want{a: {5, Suspect, false}},
		},
		{
			name:     "higher heartbeat alive clears suspect",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Suspect}},
			sender:   a,
			received: map[NodeId]MembershipValue{a: {6, remoteTS, Alive}},
			want:     map[NodeId]want{a: {6, Alive, true}},
		},
		{
			name:     "suspect for a long time is never escalated by gossip",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Suspect}},
			sender:   b,
			received: map[NodeId]MembershipValue{a: {5, remoteTS, Suspect}},
			want:     map[NodeId]want{a: {5, Suspect, false}},
		},
		{
			name:     "equal heartbeat left overrides suspect",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Suspect}},
			sender:   b,
			received: map[NodeId]MembershipValue{a: {5, remoteTS, Left}},
			want:     map[NodeId]want{a: {5, Left, true}},
		},
		{
			name:     "left with lower heartbeat overrides alive",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Alive}},
			sender:   b,
			received: map[NodeId]MembershipValue{a: {3, remoteTS, Left}},
			want:     map[NodeId]want{a: {3, Left, true}},
		},
		{
			name:     "left with higher heartbeat is recorded",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Alive}},
			sender:   a,
			received: map[NodeId]MembershipValue{a: {6, remoteTS, Left}},
			want:     map[NodeId]want{a: {6, Left, true}},
		},
		{
			name:     "left node is not revived by alive",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Left}},
			sender:   b,
			received: map[NodeId]MembershipValue{a: {9, remoteTS, Alive}},
			want:     map[NodeId]want{a: {5, Left, false}},
		},
		{
			name:     "left node is not revived by suspect",
			initial:  map[NodeId]MembershipValue{a: {5, oldTS, Left}},
			sender:   b,
			received: map[NodeId]MembershipValue{a: {9, remoteTS, Suspect}},
			want:     map[NodeId]want{a: {5, Left, false}},
		},
		{
			name:       "message from left sender is ignored",
			initial:    map[NodeId]MembershipValue{s: {1, oldTS, Left}},
			sender:     s,
			received:   map[NodeId]MembershipValue{b: {1, remoteTS, Alive}},
			want:       map[NodeId]want{s: {1, Left, false}},
			wantAbsent: []NodeId{b},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			membership_list[selfID] = MembershipValue{0, 0, Alive}
			for k, v := range tc.initial {
				membership_list[k] = v
			}

			var reply string
			if err := new(Node).ProcessHeartbeat(HeartbeatArgs{tc.received, tc.sender}, &reply); err != nil {
				t.Fatalf("unexpected err: %v", err)
			}

			for id, w := range tc.want {
				got, ok := membership_list[id]
				if !ok {
					t.Errorf("%s missing from membership list", id.IP)
					continue
				}
				if got.Heartbeat != w.hb {
					t.Errorf("%s heartbeat = %d, want %d", id.IP, got.Heartbeat, w.hb)
				}
				if got.Status != w.status {
					t.Errorf("%s status = %s, want %s", id.IP, labels[got.Status], labels[w.status])
				}
				if w.refreshed && (got.Timestamp == oldTS || got.Timestamp == remoteTS) {
					t.Errorf("%s timestamp = %d, want reset to local time", id.IP, got.Timestamp)
				}
				if !w.refreshed && got.Timestamp != oldTS {
					t.Errorf("%s timestamp changed to %d, want unchanged %d", id.IP, got.Timestamp, oldTS)
				}
			}
			for _, id := range tc.wantAbsent {
				if _, ok := membership_list[id]; ok {
					t.Errorf("%s should not be in membership list", id.IP)
				}
			}

			if len(suspect_list) != len(tc.wantSuspects) {
				t.Fatalf("suspect_list has %d entries, want %d", len(suspect_list), len(tc.wantSuspects))
			}
			for i, id := range tc.wantSuspects {
				if suspect_list[i].Node != id {
					t.Errorf("suspect_list[%d] = %v, want %v", i, suspect_list[i].Node, id)
				}
			}
		})
	}
}

func TestProcessHeartbeatUpdatesSelf(t *testing.T) {
	resetGlobals(t)
	heartbeat_counter = 2
	membership_list[selfID] = MembershipValue{2, 0, Alive}
	sender := NodeId{"a.test", PORT, 1}

	newer := NodeId{selfID.IP, PORT, 3}
	args := HeartbeatArgs{map[NodeId]MembershipValue{newer: {10, 0, Alive}}, sender}
	var reply string
	if err := new(Node).ProcessHeartbeat(args, &reply); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if node_id.Version != 3 || heartbeat_counter != 10 {
		t.Fatalf("after newer self entry: version=%d counter=%d, want 3 and 10", node_id.Version, heartbeat_counter)
	}

	// Older info about self must never move version or counter backwards
	older := NodeId{selfID.IP, PORT, 2}
	args = HeartbeatArgs{map[NodeId]MembershipValue{older: {4, 0, Alive}}, sender}
	if err := new(Node).ProcessHeartbeat(args, &reply); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if node_id.Version != 3 || heartbeat_counter != 10 {
		t.Errorf("after older self entry: version=%d counter=%d, want 3 and 10", node_id.Version, heartbeat_counter)
	}
}

func TestProcessHeartbeatDropped(t *testing.T) {
	resetGlobals(t)
	DROP_PERCENT = 100
	a := NodeId{"a.test", PORT, 1}

	var reply string
	err := new(Node).ProcessHeartbeat(HeartbeatArgs{map[NodeId]MembershipValue{a: {1, 0, Alive}}, a}, &reply)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if _, ok := membership_list[a]; ok {
		t.Error("dropped heartbeat still updated membership")
	}
}

// ---------------------------------------------------------------------------
// Membership: SingleHeartbeat (failure detection)
// Peers use dead loopback IPs so gossip dials fail fast and never reach a real node.
// ---------------------------------------------------------------------------

func TestSingleHeartbeat(t *testing.T) {
	type peer struct {
		id     NodeId
		hb     int
		ageMs  int64
		status NodeStatus
	}

	// SUSPICION_INTERVAL_MS is always infinite (math.MaxInt64, set by resetGlobals),
	// so a suspect is never promoted to failed, no matter how long it is silent.
	const hourMs int64 = 60 * 60 * 1000

	tests := []struct {
		name         string
		selfStatus   NodeStatus
		peers        []peer
		call         NodeStatus
		wantStatus   map[NodeId]NodeStatus
		wantAbsent   []NodeId
		wantCounter  int
		wantSuspects []NodeId
	}{
		{
			name: "alone: no heartbeat sent",
			call: Alive, wantCounter: 0,
		},
		{
			name:       "fresh alive peer stays alive and counter increments",
			peers:      []peer{{deadNode1, 1, 100, Alive}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Alive}, wantCounter: 1,
		},
		{
			name:       "alive peer just under failure interval stays alive",
			peers:      []peer{{deadNode1, 1, FAILURE_INTERVAL_MS - 500, Alive}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Alive}, wantCounter: 1,
		},
		{
			name:       "alive peer past failure interval becomes suspect",
			peers:      []peer{{deadNode1, 1, FAILURE_INTERVAL_MS + 1000, Alive}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Suspect}, wantCounter: 1,
			wantSuspects: []NodeId{deadNode1},
		},
		{
			name:       "alive peer silent for an hour becomes suspect, not failed",
			peers:      []peer{{deadNode1, 1, hourMs, Alive}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Suspect}, wantCounter: 1,
			wantSuspects: []NodeId{deadNode1},
		},
		{
			name:       "suspect past failure interval stays suspect",
			peers:      []peer{{deadNode1, 1, FAILURE_INTERVAL_MS + 1000, Suspect}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Suspect}, wantCounter: 1,
		},
		{
			name:       "suspect past cleanup interval stays suspect and is not removed",
			peers:      []peer{{deadNode1, 1, CLEANUP_INTERVAL_MS + 1000, Suspect}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Suspect}, wantCounter: 1,
		},
		{
			name:       "suspect silent for an hour never fails",
			peers:      []peer{{deadNode1, 1, hourMs, Suspect}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Suspect}, wantCounter: 1,
		},
		{
			name:       "left peer past cleanup interval is removed",
			peers:      []peer{{deadNode1, 1, CLEANUP_INTERVAL_MS + 1000, Left}},
			call:       Alive,
			wantAbsent: []NodeId{deadNode1}, wantCounter: 0,
		},
		{
			name:       "left peer within cleanup interval is kept",
			peers:      []peer{{deadNode1, 1, 1000, Left}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Left}, wantCounter: 1,
		},
		{
			name:       "self already left: no-op",
			selfStatus: Left,
			peers:      []peer{{deadNode1, 1, FAILURE_INTERVAL_MS + 1000, Alive}},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Alive, selfID: Left}, wantCounter: 0,
		},
		{
			name:       "leave heartbeat marks self left",
			peers:      []peer{{deadNode1, 1, 100, Alive}},
			call:       Left,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Alive, selfID: Left}, wantCounter: 1,
		},
		{
			name: "peers are evaluated independently",
			peers: []peer{
				{deadNode1, 1, FAILURE_INTERVAL_MS + 1000, Alive},
				{deadNode2, 1, hourMs, Suspect},
			},
			call:       Alive,
			wantStatus: map[NodeId]NodeStatus{deadNode1: Suspect, deadNode2: Suspect}, wantCounter: 1,
			wantSuspects: []NodeId{deadNode1},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			membership_list[selfID] = MembershipValue{0, nowMs(), tc.selfStatus}
			for _, p := range tc.peers {
				membership_list[p.id] = MembershipValue{p.hb, nowMs() - p.ageMs, p.status}
			}

			runWithTimeout(t, 5*time.Second, func() { SingleHeartbeat(tc.call) })

			for id, want := range tc.wantStatus {
				got, ok := membership_list[id]
				if !ok {
					t.Errorf("%s missing from membership list", id.IP)
					continue
				}
				if got.Status != want {
					t.Errorf("%s status = %s, want %s", id.IP, labels[got.Status], labels[want])
				}
			}
			for _, id := range tc.wantAbsent {
				if _, ok := membership_list[id]; ok {
					t.Errorf("%s should have been removed", id.IP)
				}
			}

			if heartbeat_counter != tc.wantCounter {
				t.Errorf("heartbeat_counter = %d, want %d", heartbeat_counter, tc.wantCounter)
			}
			if tc.wantCounter > 0 {
				self := membership_list[selfID]
				if self.Heartbeat != tc.wantCounter {
					t.Errorf("self heartbeat = %d, want %d", self.Heartbeat, tc.wantCounter)
				}
				if self.Status != tc.call {
					t.Errorf("self status = %s, want %s", labels[self.Status], labels[tc.call])
				}
			}

			if len(suspect_list) != len(tc.wantSuspects) {
				t.Fatalf("suspect_list has %d entries, want %d", len(suspect_list), len(tc.wantSuspects))
			}
			for i, id := range tc.wantSuspects {
				if suspect_list[i].Node != id {
					t.Errorf("suspect_list[%d] = %v, want %v", i, suspect_list[i].Node, id)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Membership: introducer
// ---------------------------------------------------------------------------

func TestJoinNetwork(t *testing.T) {
	t.Run("rejected when not introducer", func(t *testing.T) {
		resetGlobals(t)
		var reply JoinReply
		if err := new(Introducer).JoinNetwork(NodeId{"a.test", PORT, 0}, &reply); err == nil {
			t.Fatal("expected error from non-introducer")
		}
		if len(membership_list) != 0 {
			t.Errorf("membership changed: %v", membership_list)
		}
	})

	t.Run("assigns versions and shares config", func(t *testing.T) {
		resetGlobals(t)
		INTRODUCER = true
		DROP_PERCENT = 12.5
		membership_list[selfID] = MembershipValue{0, 0, Alive}
		joiner := NodeId{"a.test", PORT, 0}

		var r1 JoinReply
		if err := new(Introducer).JoinNetwork(joiner, &r1); err != nil {
			t.Fatalf("first join: %v", err)
		}
		if r1.Version != 1 {
			t.Errorf("first join version = %d, want 1", r1.Version)
		}
		if r1.SuspicionEnabled != true || r1.DropPercent != 12.5 {
			t.Errorf("config = (%v, %v), want (true, 12.5)", r1.SuspicionEnabled, r1.DropPercent)
		}
		v1 := NodeId{"a.test", PORT, 1}
		if got, ok := membership_list[v1]; !ok || got.Status != Alive || got.Heartbeat != 0 {
			t.Errorf("membership[%v] = %v (present=%v), want alive with heartbeat 0", v1, got, ok)
		}
		if _, ok := r1.MemList[selfID]; !ok {
			t.Error("reply membership missing introducer")
		}
		if _, ok := r1.MemList[v1]; !ok {
			t.Error("reply membership missing joiner")
		}

		var r2 JoinReply
		if err := new(Introducer).JoinNetwork(joiner, &r2); err != nil {
			t.Fatalf("rejoin: %v", err)
		}
		if r2.Version != 2 {
			t.Errorf("rejoin version = %d, want 2", r2.Version)
		}
		if _, ok := membership_list[NodeId{"a.test", PORT, 2}]; !ok {
			t.Error("rejoined node missing with version 2")
		}

		var r3 JoinReply
		if err := new(Introducer).JoinNetwork(NodeId{"b.test", PORT, 0}, &r3); err != nil {
			t.Fatalf("other join: %v", err)
		}
		if r3.Version != 1 {
			t.Errorf("different node version = %d, want 1 (counters are per node)", r3.Version)
		}
	})

	t.Run("reply membership is a copy", func(t *testing.T) {
		resetGlobals(t)
		INTRODUCER = true
		membership_list[selfID] = MembershipValue{0, 0, Alive}

		var reply JoinReply
		if err := new(Introducer).JoinNetwork(NodeId{"a.test", PORT, 0}, &reply); err != nil {
			t.Fatalf("join: %v", err)
		}
		delete(reply.MemList, selfID)
		if _, ok := membership_list[selfID]; !ok {
			t.Error("mutating the reply changed the introducer's membership list")
		}
	})
}

// ---------------------------------------------------------------------------
// Listing / display
// ---------------------------------------------------------------------------

func TestListSelf(t *testing.T) {
	resetGlobals(t)
	heartbeat_counter = 7
	want := "Node ID: <self.test, 4250, 1>, Heartbeat_Counter: 7"
	if got := ListSelf(); got != want {
		t.Errorf("ListSelf() = %q, want %q", got, want)
	}
}

func TestListMem(t *testing.T) {
	const header = "Node ID | Heartbeat | Timestamp | Status"

	t.Run("empty", func(t *testing.T) {
		resetGlobals(t)
		if got := ListMem(); got != header {
			t.Errorf("ListMem() = %q, want %q", got, header)
		}
	})

	t.Run("entries", func(t *testing.T) {
		resetGlobals(t)
		membership_list[selfID] = MembershipValue{3, 50, Alive}
		membership_list[NodeId{"a.test", PORT, 2}] = MembershipValue{5, 100, Suspect}

		got := ListMem()
		lines := strings.Split(got, "\n")
		if lines[0] != header {
			t.Errorf("header = %q, want %q", lines[0], header)
		}
		if len(lines) != 3 {
			t.Fatalf("got %d lines, want 3:\n%s", len(lines), got)
		}
		for _, want := range []string{
			"<self.test, 4250, 1> | 3 | 50 | alive",
			"<a.test, 4250, 2> | 5 | 100 | suspect",
		} {
			if !slices.Contains(lines, want) {
				t.Errorf("missing line %q in:\n%s", want, got)
			}
		}
	})
}

func TestDisplaySuspects(t *testing.T) {
	resetGlobals(t)
	if got := DisplaySuspects(); got != "" {
		t.Errorf("empty DisplaySuspects() = %q, want \"\"", got)
	}

	suspect_list = []SuspectItem{
		{NodeId{"a.test", PORT, 1}, 10},
		{NodeId{"b.test", PORT, 2}, 20},
	}
	want := "\n[10ms]: <a.test, 4250, 1>\n[20ms]: <b.test, 4250, 2>"
	if got := DisplaySuspects(); got != want {
		t.Errorf("DisplaySuspects() = %q, want %q", got, want)
	}
}

func TestListStore(t *testing.T) {
	resetGlobals(t)
	kv_store = map[string]int64{"k1": 1, "k2": 2}

	got := ListStore()
	lines := strings.Split(got, "\n")
	if want := fmt.Sprintf("Node IP: self.test, Node Ring ID: %d", RingPosition("self.test")); lines[0] != want {
		t.Errorf("first line = %q, want %q", lines[0], want)
	}
	if len(lines) != 3 {
		t.Fatalf("got %d lines, want 3:\n%s", len(lines), got)
	}
	for _, k := range []string{"k1", "k2"} {
		want := fmt.Sprintf("Key: %s, Key Ring ID: %d", k, RingPosition(k))
		if !slices.Contains(lines, want) {
			t.Errorf("missing line %q in:\n%s", want, got)
		}
	}
}

func TestListMemIds(t *testing.T) {
	resetGlobals(t)
	hosts := vmHosts(4)
	requireDistinctRing(t, hosts...)

	ids := map[string]NodeId{}
	for i, h := range hosts {
		id := NodeId{h, PORT, int64(i + 1)}
		ids[h] = id
		status := Alive
		if i == 2 {
			status = Suspect
		}
		membership_list[id] = MembershipValue{i * 10, int64(i * 100), status}
	}

	want := "Node ID | Node Ring ID | Heartbeat | Timestamp | Status"
	for _, h := range sortByRing(hosts) {
		id := ids[h]
		v := membership_list[id]
		want += fmt.Sprintf("\n<%s, %d, %d> | %d | %d | %d | %s", id.IP, id.Port, id.Version, RingPosition(h), v.Heartbeat, v.Timestamp, labels[v.Status])
	}

	if got := ListMemIds(); got != want {
		t.Errorf("ListMemIds() =\n%s\nwant\n%s", got, want)
	}
}

// ---------------------------------------------------------------------------
// Ring placement
// ---------------------------------------------------------------------------

func TestIdNodeMapping(t *testing.T) {
	t.Run("empty membership", func(t *testing.T) {
		resetGlobals(t)
		idNode, ids := IdNodeMapping()
		if len(ids) != 0 || len(idNode) != 0 {
			t.Errorf("got %d ids and %d map entries, want 0", len(ids), len(idNode))
		}
	})

	t.Run("ten vms", func(t *testing.T) {
		resetGlobals(t)
		hosts := vmHosts(10)
		requireDistinctRing(t, hosts...)
		for i, h := range hosts {
			membership_list[NodeId{h, PORT, int64(i + 1)}] = MembershipValue{0, 0, Alive}
		}

		idNode, ids := IdNodeMapping()
		if len(ids) != 10 || len(idNode) != 10 {
			t.Fatalf("got %d ids and %d map entries, want 10", len(ids), len(idNode))
		}
		if !slices.IsSorted(ids) {
			t.Errorf("ids not sorted: %v", ids)
		}
		seen := map[NodeId]bool{}
		for _, id := range ids {
			n := idNode[id]
			if RingPosition(n.IP) != id {
				t.Errorf("idNode[%d] = %s whose ring position is %d", id, n.IP, RingPosition(n.IP))
			}
			seen[n] = true
		}
		for k := range membership_list {
			if !seen[k] {
				t.Errorf("member %v missing from mapping", k)
			}
		}
	})
}

func TestKeyOwner(t *testing.T) {
	// Find a key away from the ring edges so rp-2 and rp+2 are valid positions
	var key string
	var rp uint64
	for i := range 1000 {
		k := fmt.Sprintf("key%d", i)
		if p := RingPosition(k); p >= 2 && p <= 1021 {
			key, rp = k, p
			break
		}
	}
	if key == "" {
		t.Fatal("could not find a suitable key")
	}

	tests := []struct {
		name string
		ids  []uint64
		want int
	}{
		{"no nodes", nil, 0},
		{"single node at key position", []uint64{rp}, 0},
		{"first node after key owns it", []uint64{rp - 1, rp + 1}, 1},
		{"node exactly at key position owns it", []uint64{rp - 2, rp - 1, rp, rp + 1}, 2},
		{"all nodes after key", []uint64{rp + 1, rp + 2}, 0},
		{"all nodes before key wraps to first", []uint64{rp - 2, rp - 1}, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := KeyOwner(key, nil, tc.ids); got != tc.want {
				t.Errorf("KeyOwner(rp=%d, %v) = %d, want %d", rp, tc.ids, got, tc.want)
			}
		})
	}
}

func TestLs(t *testing.T) {
	t.Run("empty membership", func(t *testing.T) {
		resetGlobals(t)
		want := fmt.Sprintf("Key: k, Key Ring ID: %d", RingPosition("k"))
		if got := Ls("k"); got != want {
			t.Errorf("Ls() = %q, want %q", got, want)
		}
	})

	for _, n := range []int{1, 3, 5, 8} {
		t.Run(fmt.Sprintf("%d nodes", n), func(t *testing.T) {
			resetGlobals(t)
			hosts := vmHosts(n)
			requireDistinctRing(t, hosts...)
			for i, h := range hosts {
				membership_list[NodeId{h, PORT, int64(i + 1)}] = MembershipValue{0, 0, Alive}
			}

			for _, key := range []string{"alpha", "beta", "gamma.txt", "z"} {
				want := fmt.Sprintf("Key: %s, Key Ring ID: %d", key, RingPosition(key))
				for _, h := range expectedReplicas(key, hosts) {
					want += fmt.Sprintf("\nNode IP: %s, Node Ring ID: %d", h, RingPosition(h))
				}
				if got := Ls(key); got != want {
					t.Errorf("Ls(%q) =\n%s\nwant\n%s", key, got, want)
				}
			}
		})
	}
}

func TestLsWrapsAroundRing(t *testing.T) {
	resetGlobals(t)
	hosts := vmHosts(3)
	requireDistinctRing(t, hosts...)
	for i, h := range hosts {
		membership_list[NodeId{h, PORT, int64(i + 1)}] = MembershipValue{0, 0, Alive}
	}

	sorted := sortByRing(hosts)
	lowest, highest := sorted[0], sorted[len(sorted)-1]
	maxPos := RingPosition(highest)
	if maxPos >= (1<<RING_M)-1 {
		t.Skip("highest node sits at the last ring slot, no key can be past it")
	}

	key := ""
	for i := range 100000 {
		k := fmt.Sprintf("wrap-%d", i)
		if RingPosition(k) > maxPos {
			key = k
			break
		}
	}
	if key == "" {
		t.Skip("no key found past the highest node")
	}

	lines := strings.Split(Ls(key), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d lines, want 4", len(lines))
	}
	want := fmt.Sprintf("Node IP: %s, Node Ring ID: %d", lowest, RingPosition(lowest))
	if lines[1] != want {
		t.Errorf("primary replica = %q, want %q (wrap to lowest node)", lines[1], want)
	}
}

// ---------------------------------------------------------------------------
// Command dispatch (paths that need no network)
// ---------------------------------------------------------------------------

func TestReceiveCommandLocal(t *testing.T) {
	selfPrefix := "Node ID: <self.test, 4250, 1>"

	tests := []struct {
		name          string
		command       string
		setup         func()
		wantResult    string
		wantPrefix    bool // match wantResult as a prefix instead of exactly
		wantErr       bool
		wantErrorFlag bool
		check         func(t *testing.T)
	}{
		{name: "unknown command", command: "foo", wantResult: defaultResult},
		{name: "empty command", command: "", wantResult: defaultResult},
		{name: "list_self", command: "list_self", wantResult: selfPrefix + ", Heartbeat_Counter: 0"},
		{name: "list_mem", command: "list_mem", wantResult: "Node ID | Heartbeat | Timestamp | Status", wantPrefix: true},
		{name: "list_mem_ids", command: "list_mem_ids", wantResult: "Node ID | Node Ring ID | Heartbeat | Timestamp | Status", wantPrefix: true},
		{name: "display_suspects empty", command: "display_suspects", wantResult: ""},

		{name: "display_protocol", command: "display_protocol", wantResult: "Suspicion Enabled"},

		{name: "set_drop_rate valid", command: "set_drop_rate 25",
			wantResult: "Drop rate adjusted to 25.000000%",
			check: func(t *testing.T) {
				if DROP_PERCENT != 25 {
					t.Errorf("DROP_PERCENT = %v, want 25", DROP_PERCENT)
				}
			}},
		{name: "set_drop_rate non-numeric", command: "set_drop_rate abc",
			wantResult: defaultResult, wantErr: true,
			check: func(t *testing.T) {
				if DROP_PERCENT != 0 {
					t.Errorf("DROP_PERCENT = %v, want unchanged 0", DROP_PERCENT)
				}
			}},
		{name: "set_drop_rate missing arg", command: "set_drop_rate", wantResult: defaultResult, wantErr: true},

		{name: "set_R valid", command: "set_R 3",
			wantResult: "R adjusted to 3",
			check: func(t *testing.T) {
				if R != 3 {
					t.Errorf("R = %d, want 3", R)
				}
			}},
		{name: "set_R non-numeric", command: "set_R abc",
			wantResult: defaultResult, wantErr: true,
			check: func(t *testing.T) {
				if R != 2 {
					t.Errorf("R = %d, want unchanged 2", R)
				}
			}},
		{name: "set_R missing arg", command: "set_R", wantResult: defaultResult, wantErr: true},
		{name: "set_W valid", command: "set_W 1",
			wantResult: "W adjusted to 1",
			check: func(t *testing.T) {
				if W != 1 {
					t.Errorf("W = %d, want 1", W)
				}
			}},
		{name: "set_W non-numeric", command: "set_W abc",
			wantResult: defaultResult, wantErr: true,
			check: func(t *testing.T) {
				if W != 2 {
					t.Errorf("W = %d, want unchanged 2", W)
				}
			}},
		{name: "set_W missing arg", command: "set_W", wantResult: defaultResult, wantErr: true},

		{name: "strong from eventual clears store", command: "consistency_mode strong",
			setup:      func() { STRONG = false; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Strong Consistency Enabled",
			check: func(t *testing.T) {
				if !STRONG {
					t.Error("STRONG not set")
				}
				if len(kv_store) != 0 {
					t.Errorf("store not cleared: %v", kv_store)
				}
			}},
		{name: "strong when already strong keeps store", command: "consistency_mode strong",
			setup:      func() { STRONG = true; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Strong Consistency Enabled",
			check: func(t *testing.T) {
				if len(kv_store) != 1 {
					t.Errorf("store cleared without a mode change: %v", kv_store)
				}
			}},
		{name: "eventual-RR from strong clears store", command: "consistency_mode eventual-RR",
			setup:      func() { STRONG = true; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Eventual Consistency Enabled With Read Repair",
			check: func(t *testing.T) {
				if STRONG || !READ_REPAIR {
					t.Errorf("STRONG=%v READ_REPAIR=%v, want false/true", STRONG, READ_REPAIR)
				}
				if len(kv_store) != 0 {
					t.Errorf("store not cleared: %v", kv_store)
				}
			}},
		{name: "eventual-noRR from strong clears store", command: "consistency_mode eventual-noRR",
			setup:      func() { STRONG = true; READ_REPAIR = true; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Eventual Consistency Enabled Without Read Repair",
			check: func(t *testing.T) {
				if STRONG || READ_REPAIR {
					t.Errorf("STRONG=%v READ_REPAIR=%v, want false/false", STRONG, READ_REPAIR)
				}
				if len(kv_store) != 0 {
					t.Errorf("store not cleared: %v", kv_store)
				}
			}},
		{name: "eventual-noRR from eventual-RR clears store", command: "consistency_mode eventual-noRR",
			setup:      func() { STRONG = false; READ_REPAIR = true; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Eventual Consistency Enabled Without Read Repair",
			check: func(t *testing.T) {
				if READ_REPAIR {
					t.Error("READ_REPAIR still on")
				}
				if len(kv_store) != 0 {
					t.Errorf("store not cleared: %v", kv_store)
				}
			}},
		{name: "eventual-RR from eventual-noRR clears store", command: "consistency_mode eventual-RR",
			setup:      func() { STRONG = false; READ_REPAIR = false; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Eventual Consistency Enabled With Read Repair",
			check: func(t *testing.T) {
				if !READ_REPAIR {
					t.Error("READ_REPAIR not on")
				}
				if len(kv_store) != 0 {
					t.Errorf("store not cleared: %v", kv_store)
				}
			}},
		{name: "eventual-noRR when already eventual-noRR keeps store", command: "consistency_mode eventual-noRR",
			setup:      func() { STRONG = false; READ_REPAIR = false; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Eventual Consistency Enabled Without Read Repair",
			check: func(t *testing.T) {
				if len(kv_store) != 1 {
					t.Errorf("store cleared without a mode change: %v", kv_store)
				}
			}},
		{name: "eventual-RR when already eventual-RR keeps store", command: "consistency_mode eventual-RR",
			setup:      func() { STRONG = false; READ_REPAIR = true; kv_store["k"] = 1 },
			wantResult: selfPrefix + " Eventual Consistency Enabled With Read Repair",
			check: func(t *testing.T) {
				if len(kv_store) != 1 {
					t.Errorf("store cleared without a mode change: %v", kv_store)
				}
			}},
		{name: "mode change is persisted", command: "consistency_mode strong",
			setup:      func() { STRONG = false; READ_REPAIR = false },
			wantResult: selfPrefix + " Strong Consistency Enabled",
			check: func(t *testing.T) {
				STRONG = false
				if err := LoadPersistentState(); err != nil {
					t.Fatalf("LoadPersistentState: %v", err)
				}
				if !STRONG {
					t.Error("persisted state does not have STRONG set")
				}
			}},
		{name: "consistency invalid mode", command: "consistency_mode linearizable",
			setup:      func() { STRONG = false; READ_REPAIR = true },
			wantResult: defaultResult, wantErr: true,
			check: func(t *testing.T) {
				if STRONG || !READ_REPAIR {
					t.Error("invalid mode changed consistency settings")
				}
			}},
		{name: "consistency missing arg", command: "consistency_mode", wantResult: defaultResult, wantErr: true},

		{name: "display_consistency_mode strong", command: "display_consistency_mode",
			setup: func() { STRONG = true }, wantResult: "Strong Consistency Mode Enabled"},
		{name: "display_consistency_mode eventual-RR", command: "display_consistency_mode",
			setup: func() { READ_REPAIR = true }, wantResult: "Eventual-RR Consistency Mode Enabled: R = 2, W = 2"},
		{name: "display_consistency_mode eventual-noRR", command: "display_consistency_mode",
			wantResult: "Eventual-noRR Consistency Mode Enabled: R = 2, W = 2"},
		{name: "display_consistency_mode shows updated R and W", command: "display_consistency_mode",
			setup: func() { R, W = 3, 1 }, wantResult: "Eventual-noRR Consistency Mode Enabled: R = 3, W = 1"},
		{name: "display_consistency_mode extra arg", command: "display_consistency_mode x",
			wantResult: defaultResult, wantErr: true},

		{name: "ls missing arg", command: "ls", wantResult: defaultResult, wantErr: true},
		{name: "ls with no members", command: "ls mykey",
			wantResult: fmt.Sprintf("Key: mykey, Key Ring ID: %d", RingPosition("mykey"))},
		{name: "liststore extra arg", command: "liststore x", wantResult: defaultResult, wantErr: true},
		{name: "liststore empty", command: "liststore",
			wantResult: fmt.Sprintf("Node IP: self.test, Node Ring ID: %d", RingPosition("self.test"))},

		{name: "put wrong arg count", command: "put k", wantResult: defaultResult, wantErr: true},
		{name: "get wrong arg count", command: "get k", wantResult: defaultResult, wantErr: true},
		{name: "getfromreplica wrong arg count", command: "getfromreplica vm k", wantResult: defaultResult, wantErr: true},
		{name: "get with no members is not found", command: "get k out.txt",
			wantResult: "NOT_FOUND", wantErr: true, wantErrorFlag: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			setupHome(t, true) // consistency_mode persists the store
			if tc.setup != nil {
				tc.setup()
			}

			reply, err := callCommand(tc.command, nil)

			if tc.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Errorf("unexpected err: %v", err)
			}
			if tc.wantPrefix {
				if !strings.HasPrefix(reply.Result, tc.wantResult) {
					t.Errorf("Result = %q, want prefix %q", reply.Result, tc.wantResult)
				}
			} else if reply.Result != tc.wantResult {
				t.Errorf("Result = %q, want %q", reply.Result, tc.wantResult)
			}
			if reply.Error != tc.wantErrorFlag {
				t.Errorf("Error flag = %v, want %v", reply.Error, tc.wantErrorFlag)
			}
			if tc.check != nil {
				tc.check(t)
			}
		})
	}
}

func TestReceiveCommandExitAndLeave(t *testing.T) {
	tests := []struct{ command, suffix string }{
		{"exit", " Failed"},
		{"leave", " Left"},
	}
	for _, tc := range tests {
		t.Run(tc.command, func(t *testing.T) {
			resetGlobals(t)
			wg.Add(1) // main() normally does this; Done() would panic otherwise

			reply, err := callCommand(tc.command, nil)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if want := "Node ID: <self.test, 4250, 1>" + tc.suffix; reply.Result != want {
				t.Errorf("Result = %q, want %q", reply.Result, want)
			}

			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("command did not release the main WaitGroup")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// CLI contract (run_cmd.go)
//
// run_cmd.go sends a CommandPayload to Node.ReceiveCommand on one VM (VM=n) or
// all ten (VM=0), prints reply.Result, and, when reply.Error is false, writes
// reply.Data to cli/data/<localfile> for "get k <localfile>" and
// "getfromreplica <vm> k <localfile>". "multiput" is handled entirely on the
// client and never sent. These tests pin the reply fields that client relies on.
// ---------------------------------------------------------------------------

func TestCLINonGetRepliesCarryNoData(t *testing.T) {
	commands := []string{
		"list_mem",
		"list_self",
		"list_mem_ids",
		"display_suspects",
		"display_protocol",
		"set_drop_rate 5",
		"ls k",
		"liststore",
		"consistency_mode eventual-noRR",
		"display_consistency_mode",
		"put k local.txt",
		"bogus",
	}
	for _, c := range commands {
		t.Run(c, func(t *testing.T) {
			resetGlobals(t)
			setupHome(t, true)

			reply, err := callCommand(c, []byte("local file bytes"))
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if len(reply.Data) != 0 {
				t.Errorf("Data = %q, want empty for a non-get command", reply.Data)
			}
		})
	}
}

func TestCLIPutIgnoresLocalFilename(t *testing.T) {
	// With no members there are no replicas to dial, so this isolates how the
	// server parses the command: key is arg 1, arg 2 is the CLI's local file.
	tests := []struct {
		name    string
		command string
		file    []byte
	}{
		{"plain local file", "put k local.txt", []byte("contents")},
		{"different local file, same key", "put k other.txt", []byte("contents")},
		{"local file in subfolder", "put k sub/file.txt", []byte("x")},
		{"empty local file", "put k empty.txt", []byte{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			dir := setupHome(t, true)

			reply, err := callCommand(tc.command, tc.file)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			wantResult := fmt.Sprintf("Status: Added, Key ID: %d\n", RingPosition("k"))
			if reply.Result != wantResult || reply.Error {
				t.Errorf("reply = {%q, Error=%v}, want success", reply.Result, reply.Error)
			}

			// The server must never create a file named after the CLI's local filename
			local := strings.Split(tc.command, " ")[2]
			if _, statErr := os.Stat(filepath.Join(dir, local)); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("server touched the CLI's local filename %q (stat err=%v)", local, statErr)
			}
		})
	}
}

func TestCLIGetFailureSetsErrorFlag(t *testing.T) {
	// A failed get must return an error (over RPC the client then skips its
	// local write) and set the Error flag, so run_cmd.go never overwrites the
	// user's local file with empty data.
	tests := []struct {
		name    string
		command string
		strong  bool
		members []NodeId
	}{
		{"eventual get with no members", "get k out.txt", false, nil},
		{"eventual get with all replicas down", "get k out.txt", false, []NodeId{deadNode1}},
		{"strong get with all replicas down", "get k out.txt", true, []NodeId{deadNode1, deadNode2}},
		{"strong get with no members", "get k out.txt", true, nil},
		{"getfromreplica on a down replica", "getfromreplica 127.0.0.2 k out.txt", false, []NodeId{deadNode1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			setupHome(t, true)
			STRONG = tc.strong
			ips := []string{}
			for _, m := range tc.members {
				membership_list[m] = MembershipValue{0, nowMs(), Alive}
				ips = append(ips, m.IP)
			}
			requireDistinctRing(t, ips...)

			var reply shared.ResultPayload
			var err error
			runWithTimeout(t, 5*time.Second, func() { reply, err = callCommand(tc.command, nil) })

			if err == nil {
				t.Error("expected an error so the RPC call fails on the client")
			}
			if !reply.Error {
				t.Errorf("Error flag is false, so run_cmd would overwrite %q with %q (Result %q)",
					localFileArg(tc.command), reply.Data, reply.Result)
			}
			if len(reply.Data) != 0 {
				t.Errorf("Data = %q, want empty on failure", reply.Data)
			}
			if reply.Result == "" {
				t.Error("Result is empty, run_cmd would print nothing useful")
			}
		})
	}
}

func TestCLIMultiputIsNotExecutedByServer(t *testing.T) {
	resetGlobals(t)
	setupHome(t, true)

	reply, err := callCommand("multiput k fa26-cs425-6101.cs.illinois.edu fa26-cs425-6102.cs.illinois.edu", nil)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if reply.Result != defaultResult {
		t.Errorf("Result = %q, want %q", reply.Result, defaultResult)
	}
	if len(kv_store) != 0 {
		t.Errorf("multiput changed the store: %v", kv_store)
	}
}

func TestCLIWhitespaceMatchesClientParsing(t *testing.T) {
	// Both sides split on single spaces, so malformed spacing must be rejected
	// by the server and must not produce data run_cmd would write locally.
	tests := []struct {
		name    string
		command string
		wantErr bool // wrong arg counts error; an empty command name falls to the default case
	}{
		{"double space in get", "get  k out.txt", true},
		{"trailing space in get", "get k out.txt ", true},
		{"trailing space in put", "put k local.txt ", true},
		{"leading space", " get k out.txt", false},
		{"double space in getfromreplica", "getfromreplica  127.0.0.2 k out.txt", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetGlobals(t)
			setupHome(t, true)

			reply, err := callCommand(tc.command, []byte("local file bytes"))
			if tc.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Errorf("unexpected err: %v", err)
			}
			if reply.Result != defaultResult {
				t.Errorf("Result = %q, want %q", reply.Result, defaultResult)
			}
			if len(reply.Data) != 0 {
				t.Errorf("Data = %q, want empty", reply.Data)
			}
		})
	}
}

func TestCLIRepeatedModeCommandsAreStable(t *testing.T) {
	// A node can receive the same mode command more than once (re-running
	// run_cmd with VM=0). Repeating it must give the same reply and must not
	// wipe data stored since the first one.
	commands := []string{
		"set_drop_rate 10",
		"consistency_mode strong",
		"consistency_mode eventual-RR",
		"consistency_mode eventual-noRR",
	}
	for _, c := range commands {
		t.Run(c, func(t *testing.T) {
			resetGlobals(t)
			setupHome(t, true)

			first, err := callCommand(c, nil)
			if err != nil {
				t.Fatalf("first call: %v", err)
			}
			kv_store["written-after-first"] = 1

			second, err := callCommand(c, nil)
			if err != nil {
				t.Fatalf("second call: %v", err)
			}
			if first.Result != second.Result {
				t.Errorf("replies differ: %q vs %q", first.Result, second.Result)
			}
			if _, ok := kv_store["written-after-first"]; !ok {
				t.Error("repeating the same mode cleared the store")
			}
		})
	}
}