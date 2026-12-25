package main

import (
	"bufio"
	"fmt"
	"log"
	"mp4/shared"
	"net/rpc"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	// "time"
)

// VM=[num] USER=[string] go run_cmd.go [command]
var wg sync.WaitGroup

const VMS int = 10
var VM int
var USER string

const REPO_ROOT string = "/fa26_cs425_.group-mp_.team-61/mp4"

var PORT int = 4250

func RunMultiput(multiput string, key string, bytes string, vm string, wg *sync.WaitGroup) {
	cmd := fmt.Sprintf("bash %s %s %s %s %s", multiput, USER, vm, key, bytes)
	go_cmd := exec.Command("bash", "-c", cmd)

	go_cmd.Output()

	wg.Done()
}

func MultiPut(command string) bool {
	command_split := strings.Split(command, " ")
	if (len(command_split) >= 4 && command_split[0] == "multiput") {
		home, _ := os.UserHomeDir()
		multiput := home+REPO_ROOT+"/scripts/dkvs/multiput.sh"

		key := command_split[1]
		bytes := command_split[2]
		var wg sync.WaitGroup
		for _, vm := range command_split[3:] {
			wg.Add(1)
			go RunMultiput(multiput, key, bytes, vm, &wg)
		}
		wg.Wait()
		return true
	}
	return false
}

func ReadData(command string) (shared.CommandPayload, error) {
	home, _ := os.UserHomeDir()
	repo_root := home+REPO_ROOT
	
	to_return := shared.CommandPayload{Command: command, Data: []byte{}}
	command_split := strings.Split(command, " ")
	if (len(command_split) == 3 && command_split[0] == "put") {
		localfilename := command_split[2]
		bytes, err := os.ReadFile(repo_root+"/cli/data/"+localfilename)
		if err != nil {
			return to_return, err
		}
		to_return.Data = bytes
	}
	return to_return, nil
}

func WriteData(data []byte, command string) error {
	home, _ := os.UserHomeDir()
	repo_root := home+REPO_ROOT

	command_split := strings.Split(command, " ")
	if ((len(command_split) == 3 && command_split[0] == "get") || (len(command_split) == 4 && command_split[0] == "getfromreplica")) {
		var localfilename string
		if command_split[0] == "get" {
			localfilename = command_split[2]
		} else {
			localfilename = command_split[3]
		}
		err := os.WriteFile(repo_root+"/cli/data/"+localfilename, data, 0666)
		return err
	}
	if len(command_split) == 2 && command_split[0] == "final_stage_output" {
		return os.WriteFile(repo_root+"/cli/data/"+command_split[1], data, 0666)
	}
	if len(command_split) == 4 && command_split[0] == "dump_log" {
		return os.WriteFile(repo_root+"/cli/data/"+command_split[3], data, 0666)
	}
	return nil
}

func SendCommand(command string, i int) error {
	if MultiPut(command) {
		fmt.Println("Multiput Executed")
		return nil
	}

	vm := fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", i)

	client, err := rpc.DialHTTP("tcp", vm+":"+strconv.Itoa(PORT))
	if err != nil {
		fmt.Printf("VM %d: Dialing: %s\n", i, err.Error())
		wg.Done()
		return err
	}

	var reply shared.ResultPayload
	command_payload, err := ReadData(command)

	if (err != nil) {
		fmt.Printf("VM %d: File Read: %s\n", i, err.Error())
		wg.Done()
		return err
	}


	err = client.Call("Node.ReceiveCommand", command_payload, &reply)
	if err != nil {
		fmt.Printf("VM %d: RPC: %s\n", i, err.Error())
		wg.Done()
		return err
	}
	client.Close()

	fmt.Printf("VM %d: %s\n", i, reply.Result)

	if !reply.Error {
		err = WriteData(reply.Data, command_payload.Command)

		if (err != nil) {
			fmt.Printf("VM %d: File Write: %s\n", i, err.Error())
			wg.Done()
			return err
		}
	}

	wg.Done()

	return nil
}

func SendAll(command string) {
	for i := 0; i < VMS; i++ {
		wg.Add(1)
		go SendCommand(command, i+1)
	}

	wg.Wait()
}

func PerformanceStats() {
	home, _ := os.UserHomeDir()
	repo_root := home + REPO_ROOT
	file, err := os.Open(repo_root + "/src/data/performance.log")

	if err != nil {
		log.Fatal(err.Error())
	}

	scanner := bufio.NewScanner(file)

	count := 0
	tot_latency := 0
	for scanner.Scan() {
		line := scanner.Text()
		
		lat, _ := strconv.Atoi(line)
		tot_latency += lat
		count++
	}

	if scanner.Err() != nil {
		log.Fatal(scanner.Err())
	}

	fmt.Printf("Average Latency: %f, Throughput: %f\n", float64(tot_latency)/float64(count), float64(count)/180)
}

func main() {
	if len(os.Args) != 2 {
		fmt.Println("Error: Please provide correct input")
		return
	}

	cmd := os.Args[1]

	if cmd == "performance" {
		PerformanceStats()
		return
	}

	VM, err := strconv.Atoi(os.Getenv("VM"))
	USER = os.Getenv("USER")

	if (err != nil || VM < 0 || VM > VMS) {
		log.Fatal("VM number not configured properly")
	}

	PORT, err = strconv.Atoi(os.Getenv("PORT"))
	if err != nil {
		PORT = 4250
	}

	// start := time.Now().UnixMilli()

	if VM == 0 {
		SendAll(cmd)
	} else {
		wg.Add(1)
		SendCommand(cmd, VM)
	}

	// latency := time.Now().UnixMilli()-start

	// home, _ := os.UserHomeDir()
	// repo_root := home + REPO_ROOT
	// file, err := os.OpenFile(repo_root + "/src/data/performance.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)

	// if err == nil {
	// 	defer file.Close()
	// 	file.WriteString(fmt.Sprintf("%d\n", latency))
	// }
}
