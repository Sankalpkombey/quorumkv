// Command checker checks a chaos history file (D18) for linearizability with
// Porcupine, using the KV model in D22.
//
// Usage: go run ./checker [-timeout 2m] [-viz out.html] <history.jsonl | history.jsonl.gz>
//
// Exit codes: 0 linearizable, 1 NOT linearizable, 2 bad input, 3 timed out
// (no verdict: never treat that as a pass).
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/anishathalye/porcupine"
)

func main() {
	timeout := flag.Duration("timeout", 2*time.Minute, "give up (exit 3) after this long")
	viz := flag.String("viz", "", "on a violation, write Porcupine's HTML visualization here")
	flag.Parse()
	if flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: checker [-timeout d] [-viz out.html] <history.jsonl[.gz]>")
		os.Exit(2)
	}
	ops, st, err := LoadHistory(flag.Arg(0))
	if err != nil {
		fmt.Fprintln(os.Stderr, "checker:", err)
		os.Exit(2)
	}
	fmt.Printf("ops %d, kept %d (unknown writes %d), dropped: failed %d, unknown reads %d\n",
		st.Ops, len(ops), st.Unknown, st.DroppedFailed, st.DroppedOpen)

	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(kvModel, ops, *timeout)
	fmt.Printf("keys %d, checked in %s\n", len(partitionByKey(ops)), time.Since(start).Round(time.Millisecond))

	switch res {
	case porcupine.Ok:
		fmt.Println("LINEARIZABLE")
	case porcupine.Unknown:
		fmt.Println("TIMED OUT: no verdict")
		os.Exit(3)
	case porcupine.Illegal:
		fmt.Println("NOT LINEARIZABLE")
		for _, k := range badKeys(ops) {
			fmt.Println("  violation on key", k)
		}
		if *viz != "" {
			if err := porcupine.VisualizePath(kvModel, info, *viz); err != nil {
				fmt.Fprintln(os.Stderr, "checker: visualization:", err)
			} else {
				fmt.Println("  visualization:", *viz)
			}
		}
		os.Exit(1)
	}
}

// badKeys rechecks each key on its own and returns the ones that fail, so a
// violation names its key. Only called after the full check said Illegal.
func badKeys(ops []porcupine.Operation) []string {
	var bad []string
	for _, part := range partitionByKey(ops) {
		if !porcupine.CheckOperations(kvModel, part) {
			bad = append(bad, part[0].Input.(Input).Key)
		}
	}
	return bad
}
