// Command checker checks a chaos history file (D18) for linearizability with
// Porcupine, using the KV model in D22.
//
// Usage: go run ./checker <history.jsonl | history.jsonl.gz>
//
// For now it only loads the file and prints what it kept; the check itself is
// added once the model (model.go) exists.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: checker <history.jsonl[.gz]>")
		os.Exit(2)
	}
	ops, st, err := LoadHistory(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "checker:", err)
		os.Exit(2)
	}
	fmt.Printf("ops %d, kept %d (unknown writes %d), dropped: failed %d, unknown reads %d\n",
		st.Ops, len(ops), st.Unknown, st.DroppedFailed, st.DroppedOpen)
}
