package main

import (
	"bufio"
	"fmt"
	"net/rpc"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var wg sync.WaitGroup

const VMS int = 10
const PORT int = 42500

const REPO_ROOT string = "~/fa26_cs425_.group-mp_.team-61/"

type grepOutput struct {
	machine int
	output  string
	latency time.Duration
	count   int
}

func GatherGrep(grep_cmd string, i int, c chan grepOutput) {
	start := time.Now()

	vm := fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", i)

	temp_cmd := fmt.Sprintf("%s -r --include=\"machine.%d.log\" --exclude-dir=logs %s", grep_cmd, i, REPO_ROOT)

	client, err := rpc.DialHTTP("tcp", vm+":"+strconv.Itoa(PORT))
	if err != nil {
		fmt.Println("Dialing:", err)

		c <- grepOutput{i, "", time.Since(start), 0}
	} else {
		var reply string

		err = client.Call("GrepServer.RunGrep", &temp_cmd, &reply)
		if err != nil {
			c <- grepOutput{i, "", time.Since(start), 0}
		} else {
			c <- grepOutput{i, reply, time.Since(start), len(strings.Split(reply, "\n")) - 1}
		}
	}

	wg.Done()
}

func DistributedGrep(vms int, grep_cmd string, print bool) (line_counts [VMS]grepOutput, tot_lines int) {
	channel := make(chan grepOutput, vms)

	for i := 0; i < vms; i++ {
		wg.Add(1)
		go GatherGrep(grep_cmd, i+1, channel)
	}

	wg.Wait()

	total_lines := 0
	var lines [VMS]grepOutput
	for i := 0; i < vms; i++ {
		out := <-channel

		if print {
			fmt.Printf("machine.%d.log (%d line(s)) - %s:\n", out.machine, out.count, out.latency)
			fmt.Println(out.output)
		}

		total_lines += out.count
		lines[out.machine-1] = out
	}

	return lines, total_lines
}

func main() {
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("Enter your grep command: ")
		grep_cmd, _ := reader.ReadString('\n')
		grep_cmd = grep_cmd[:len(grep_cmd)-1]

		if grep_cmd == "exit" {
			break
		}

		if grep_cmd[:4] != "grep" {
			continue
		}

		fmt.Println()

		lines, total_lines := DistributedGrep(VMS, grep_cmd, true)

		var max_latency time.Duration
		for i := 0; i < VMS; i++ {
			fmt.Printf("machine.%d.log: %d (%s)\n", i+1, lines[i].count, lines[i].latency)
			if i == 0 || lines[i].latency > max_latency {
				max_latency = lines[i].latency
			}
		}

		fmt.Printf("Total lines returned: %d (%s)\n", total_lines, max_latency)
		fmt.Println("===============================================")
	}
}
