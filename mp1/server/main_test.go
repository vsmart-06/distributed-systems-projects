package main

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"strings"
)

var USER string = os.Getenv("USER")
const REPO_ROOT string = "~/fa26_cs425_.group-mp_.team-61/mp1"

func SplitTestBankForOne(t *testing.T, test_word string) int {
	home, _ := os.UserHomeDir()
	repo_root := home+"/fa26_cs425_.group-mp_.team-61/mp1"
	file, err := os.Open(repo_root+"/tests/test_bank.log")

	fileScanner := bufio.NewScanner(file)
	lineCount := 0
	for fileScanner.Scan() {
		lineCount++
	}

	if fileScanner.Err() != nil {
		t.Fatalf("Failed to read log file properly: %s", fileScanner.Err())
	}

	a := rand.IntN(lineCount)
	b := rand.IntN(lineCount - a)

	c := fmt.Sprintf("sed -n '%d, %dp' %s/tests/test_bank.log | grep -c '%s'", a, a+b-1, repo_root, test_word)

	cmd := exec.Command("bash", "-c", c)

	out, err := cmd.Output()
	if err != nil {
		if _, ok := err.(*exec.ExitError); ok {
			t.Logf("Pattern not found: %s\n", err)
		} else {
			t.Fatalf("Failed to split properly: %s", err)
		}
	}

	tot, err := strconv.Atoi(string(out)[:len(string(out))-1])
	if (err != nil) {
		t.Fatalf("Atoi conversion error: %s", err)
	}

	c = fmt.Sprintf("bash %s/scripts/test_split.sh %s %d %d %d", repo_root, USER, 0, a, a+b-1)
	cmd = exec.Command("bash", "-c", c)

	out, err = cmd.Output()
	if err != nil {
		t.Fatalf("Failed to send new logs to VM: %s", err)
	}

	return tot
}

func Server(t *testing.T, test_word string) {
	tot := SplitTestBankForOne(t, test_word)
	
	gServer := new(GrepServer)
	gCmd := fmt.Sprintf("grep '%s' %s/machine.0.log", test_word, REPO_ROOT)
	var reply string
	err := gServer.RunGrep(&gCmd, &reply)

	if err != nil && reply != "Pattern not found" {
		t.Fatalf("Server Error: %s", err)
	}
	
	cnt := len(strings.Split(reply, "\n"))-1
	
	t.Logf("Ground truth: %d", tot)
	t.Logf("Server: %d", cnt)
	if cnt != tot {
		t.Error("Server returned incorrect grep")
	}
}

func Test1(t *testing.T) {Server(t, " the ")}
func Test2(t *testing.T) {Server(t, " this ")}
func Test3(t *testing.T) {Server(t, " about ")}
func Test4(t *testing.T) {Server(t, " that ")}
func Test5(t *testing.T) {Server(t, " how ")}
func Test6(t *testing.T) {Server(t, " then ")}
func Test7(t *testing.T) {Server(t, " thing ")}
func Test8(t *testing.T) {Server(t, " sport ")}
func Test9(t *testing.T) {Server(t, " rally ")}
func Test10(t *testing.T) {Server(t, " happy ")}
func Test11(t *testing.T) {Server(t, " susu ")}
func Test12(t *testing.T) {Server(t, "sorts of challenges")}

