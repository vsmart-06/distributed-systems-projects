//  Accept all lines that contain pattern A. (pattern A will be provided during the demo.) You need to perform case-sensitive string matching.
//
// Operator protocol (shared by RainStorm tasks and the Spark comparison jobs):
//   - stdin:  one tuple per line, "key\tvalue\n" (split on the FIRST tab; keys never contain tabs)
//   - stdout: for each input tuple, zero or more output tuples "key\tvalue\n", followed by one
//     empty line marking the end of that input tuple's outputs
//   - stdout is flushed after every input tuple, so the caller never waits on buffered output
//   - the operator exits when stdin is closed
package main

import (
	"bufio"
	"os"
	"strings"
	"fmt"
)


func main() {

	if (len(os.Args) != 2) {
		fmt.Fprintln(os.Stderr, "usage: app2_stage1 <pattern>")
		os.Exit(1)
	}

	pattern := os.Args[1]

	in := bufio.NewReaderSize(os.Stdin, 1<<20)
	out := bufio.NewWriterSize(os.Stdout, 1<<16)
	defer out.Flush()

	for {
		line, err := in.ReadString('\n')
		if len(line) > 0 {
			key, value, _ := strings.Cut(strings.TrimSuffix(line, "\n"), "\t")

			if strings.Contains(value, pattern) {
				out.WriteString(key + "\t" + value + "\n") // the one output tuple
			}
			out.WriteString("\n")                      // end of this input's outputs
			out.Flush()
		}
		if err != nil { // io.EOF: the caller closed stdin
			return
		}
	}
}
