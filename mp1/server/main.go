package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

const PORT int = 42500

type GrepServer int64

func (f *GrepServer) RunGrep(cmd *string, reply *string) error {
	go_cmd := exec.Command("bash", "-c", *cmd)

	output, err := go_cmd.Output()
	if err != nil {
		if _, ok := err.(*exec.ExitError); ok {
        	*reply = "Pattern not found"
        } else {
            *reply = fmt.Sprintf("Error executing command: %s", err)
        }
	} else {
		*reply = string(output)
	}

	fmt.Printf("[%s] Responded to client with %s\n", time.Now().Local(), *reply)
	return err
} 

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		fmt.Printf("[%s] Caught the kill signal\n", time.Now().Local())
		os.Exit(0)
	}()

	host := new(GrepServer)

	rpc.Register(host)
    rpc.HandleHTTP()

	l, e := net.Listen("tcp", ":"+strconv.Itoa(PORT))
    if e != nil {
        log.Fatalf("[%s] Listen error: %s\n", time.Now().Local(), e)
    } else {
		fmt.Printf("[%s] Ready to receive connections...\n", time.Now().Local())

		http.Serve(l, nil)
	}
}
