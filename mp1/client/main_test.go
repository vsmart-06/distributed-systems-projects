package main

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"testing"
)

var USER string = os.Getenv("USER")

func SplitTestBank(t *testing.T, test_word string) ([VMS]int, int) {
	home, _ := os.UserHomeDir()
	repo_root := home+"/fa26_cs425_.group-mp_.team-61/mp1"
	file, _ := os.Open(repo_root+"/tests/test_bank.log")

	fileScanner := bufio.NewScanner(file)
	lineCount := 0
	for fileScanner.Scan() {
		lineCount++
	}

	if fileScanner.Err() != nil {
		t.Fatalf("Failed to read log file properly: %s", fileScanner.Err())
	}

	var counter [VMS]int
	tot := 0

	for i := 0; i < VMS; i++ {
		a := rand.IntN(lineCount)
		b := rand.IntN(lineCount - a)

		c := fmt.Sprintf("sed -n '%d, %dp' %s/tests/test_bank.log | grep -c '%s'", a, a+b-1, repo_root, test_word)

		cmd := exec.Command("bash", "-c", c)

		out, err := cmd.Output()
		if err != nil {
			if _, ok := err.(*exec.ExitError); ok {
				t.Logf("VM %d: Pattern not found: %s\n", i+1, err)
			} else {
				t.Fatalf("Failed to split properly: %s", err)
			}
		}

		counter[i], err = strconv.Atoi(string(out)[:len(string(out))-1])
		if err != nil {
			t.Fatalf("Atoi conversion error: %s", err)
		}
		tot += counter[i]

		c = fmt.Sprintf("bash %s/scripts/test_split.sh %s %d %d %d", repo_root, USER, i+1, a, a+b-1)
		cmd = exec.Command("bash", "-c", c)

		out, err = cmd.Output()
		if err != nil {
			t.Fatalf("Failed to send new logs to VM: %s", err)
		}
	}

	return counter, tot
}

func ClientAndServer(t *testing.T, test_word string) {
	grep_query := fmt.Sprintf("grep -n '%s'", test_word)

	counter, tot := SplitTestBank(t, test_word)

	t.Log("Finished creating test files")
	
	lines, tot_lines := DistributedGrep(VMS, grep_query, false)

	for i := 0; i < VMS; i++ {
		t.Logf("VM %d, Ground Truth: %d, Server Returned: %d", i+1, counter[i], lines[i].count)
	} 

	t.Logf("Total count ground truth: %d\n", tot)
	t.Logf("Total count distributed grep: %d\n", tot_lines)

	if tot != tot_lines {
		t.Errorf("Needed total %d lines, got %d lines", tot, tot_lines)
		return
	}

	for i := 0; i < VMS; i++ {
		if counter[i] != lines[i].count {
			t.Errorf("VM %d needed %d lines, got %d lines", i+1, counter[i], lines[i].count)
		}
	}
}

func Test1(t *testing.T) {ClientAndServer(t, " the ")}
func Test2(t *testing.T) {ClientAndServer(t, " this ")}
func Test3(t *testing.T) {ClientAndServer(t, " about ")}
func Test4(t *testing.T) {ClientAndServer(t, " that ")}
func Test5(t *testing.T) {ClientAndServer(t, " how ")}
func Test6(t *testing.T) {ClientAndServer(t, " then ")}
func Test7(t *testing.T) {ClientAndServer(t, " thing ")}
func Test8(t *testing.T) {ClientAndServer(t, " sport ")}
func Test9(t *testing.T) {ClientAndServer(t, " rally ")}
func Test10(t *testing.T) {ClientAndServer(t, " happy ")}
func Test11(t *testing.T) {ClientAndServer(t, " susu ")}
func Test12(t *testing.T) {ClientAndServer(t, "sorts of challenges")}
