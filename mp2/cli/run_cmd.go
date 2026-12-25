package main

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"net/rpc"
)

var wg sync.WaitGroup

const VMS int = 10
var VM int


// VM=[num] go run_cmd.go [command]

func SendCommand(command string, i int) error {
	vm := fmt.Sprintf("fa26-cs425-61%02d.cs.illinois.edu", i)

	client, err := rpc.DialHTTP("tcp", vm+":4250")
	if err != nil {
		fmt.Printf("VM %d: Dialing: %s\n", i, err.Error())
		wg.Done()
		return err
	}

	var reply string
	err = client.Call("Node.ReceiveCommand", command, &reply)
	if err != nil {
		fmt.Printf("VM %d: RPC: %s\n", i, err.Error())
		wg.Done()
		return err
	}
	client.Close()

	fmt.Printf("VM %d: %s\n", i, reply)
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

func main() {
	if len(os.Args) != 2 {
		fmt.Println("Error: Please provide correct input")
		return
	}

	cmd := os.Args[1]
	VM, err := strconv.Atoi(os.Getenv("VM"))

	if (err != nil || VM < 0 || VM > VMS) {
		log.Fatal("VM number not configured properly")
	}

	if VM == 0 {
		SendAll(cmd)
	} else {
		wg.Add(1)
		SendCommand(cmd, VM)
	}
}
