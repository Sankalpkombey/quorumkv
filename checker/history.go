package main

// Loading a chaos history file (D18) into Porcupine operations (D22).
//
// Each line of the file is one JSON record. Only "op" records are used. What
// happens to each operation depends on its outcome:
//   - ok:      kept, with its real return time and output.
//   - failed:  dropped. A failed write definitely didn't apply, and a failed
//              read observed nothing, so neither constrains the state.
//   - unknown: kept only for writes, with return time math.MaxInt64 and
//              Output.Unknown set, so the model doesn't check its result and
//              Porcupine may place it anywhere after its start (or last,
//              which is the same as never).

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"strings"

	"github.com/anishathalye/porcupine"
)

// Input is what an operation asked for. The model's Step reads it.
type Input struct {
	Op           string // "get", "put" or "cas"
	Key          string
	Value        string // put: the value written; cas: the new value
	Expected     string // cas only
	ExpectAbsent bool   // cas only
}

// Output is what an operation got back. The model's Step reads it.
type Output struct {
	Unknown bool   // an open write (D22): the model must not check Status or Value
	Status  string // "OK", "NOT_FOUND" or "CAS_FAILED"; empty when Unknown
	Value   string // get with Status "OK": the value read
}

// record is one line of the history file, as the harness writes it (D18).
// Pointers tell "null" apart from an empty string or zero.
type record struct {
	Type         string  `json:"type"`
	ID           string  `json:"id"`
	Client       string  `json:"client"`
	F            string  `json:"f"`
	Key          string  `json:"key"`
	Value        *string `json:"value"`
	Expected     *string `json:"expected"`
	ExpectAbsent *bool   `json:"expect_absent"`
	StartNs      *int64  `json:"start_ns"`
	EndNs        *int64  `json:"end_ns"`
	Outcome      string  `json:"outcome"`
	Result       *string `json:"result"`
	Status       string  `json:"status"`
}

// Stats counts what the loader did with the file's operations.
type Stats struct {
	Ops           int // "op" records read
	Kept          int // operations handed to Porcupine
	Unknown       int // kept writes with an unknown outcome
	DroppedFailed int // failed operations (dropped)
	DroppedOpen   int // unknown reads (dropped; D18 records these as failed, so expect 0)
}

// LoadHistory reads a history file (.jsonl, or .jsonl.gz for gzipped fixtures,
// D21) and returns the operations to check.
func LoadHistory(path string) ([]porcupine.Operation, Stats, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, Stats{}, err
	}
	defer f.Close()

	var r io.Reader = f
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return nil, Stats{}, fmt.Errorf("%s: %w", path, err)
		}
		defer gz.Close()
		r = gz
	}
	return parseHistory(r, path)
}

// parseHistory does the work of LoadHistory; name is only used in errors.
func parseHistory(r io.Reader, name string) ([]porcupine.Operation, Stats, error) {
	var (
		ops     []porcupine.Operation
		st      Stats
		clients = map[string]int{} // Porcupine wants small ints, numbered from 0
	)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024) // allow lines up to 1 MiB
	for line := 1; sc.Scan(); line++ {
		if len(strings.TrimSpace(sc.Text())) == 0 {
			continue
		}
		var rec record
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			return nil, st, fmt.Errorf("%s:%d: %w", name, line, err)
		}
		if rec.Type != "op" {
			continue
		}
		st.Ops++
		op, keep, err := toOperation(rec, &st)
		if err != nil {
			return nil, st, fmt.Errorf("%s:%d (%s): %w", name, line, rec.ID, err)
		}
		if !keep {
			continue
		}
		id, ok := clients[rec.Client]
		if !ok {
			id = len(clients)
			clients[rec.Client] = id
		}
		op.ClientId = id
		ops = append(ops, op)
		st.Kept++
	}
	if err := sc.Err(); err != nil {
		return nil, st, fmt.Errorf("%s: %w", name, err)
	}
	return ops, st, nil
}

// toOperation turns one op record into a Porcupine operation. keep is false
// for operations that are dropped (failed ones, and unknown reads).
func toOperation(rec record, st *Stats) (op porcupine.Operation, keep bool, err error) {
	in := Input{Op: rec.F, Key: rec.Key, Value: str(rec.Value), Expected: str(rec.Expected)}
	if rec.ExpectAbsent != nil {
		in.ExpectAbsent = *rec.ExpectAbsent
	}
	switch rec.F {
	case "get", "put", "cas":
	default:
		return op, false, fmt.Errorf("unknown f %q", rec.F)
	}
	if rec.Key == "" {
		return op, false, fmt.Errorf("empty key")
	}
	if rec.StartNs == nil {
		return op, false, fmt.Errorf("missing start_ns")
	}

	switch rec.Outcome {
	case "failed":
		st.DroppedFailed++
		return op, false, nil

	case "unknown":
		if rec.F == "get" {
			st.DroppedOpen++
			return op, false, nil
		}
		if rec.EndNs != nil {
			// D18: an unknown write must stay open, or the checker would force
			// it to have applied before the client gave up.
			return op, false, fmt.Errorf("unknown write has end_ns set")
		}
		st.Unknown++
		return porcupine.Operation{
			Input:    in,
			Call:     *rec.StartNs,
			Output:   Output{Unknown: true},
			Return:   math.MaxInt64,
			Metadata: rec.ID,
		}, true, nil

	case "ok":
		if rec.EndNs == nil {
			return op, false, fmt.Errorf("ok operation without end_ns")
		}
		out := Output{Status: rec.Status}
		switch {
		case rec.F == "get" && rec.Status == "OK":
			if rec.Result == nil {
				return op, false, fmt.Errorf("get OK without a result")
			}
			out.Value = *rec.Result
		case rec.F == "get" && rec.Status == "NOT_FOUND":
		case rec.F == "put" && rec.Status == "OK":
		case rec.F == "cas" && (rec.Status == "OK" || rec.Status == "NOT_FOUND" || rec.Status == "CAS_FAILED"):
		default:
			return op, false, fmt.Errorf("ok %s with status %q", rec.F, rec.Status)
		}
		return porcupine.Operation{
			Input:    in,
			Call:     *rec.StartNs,
			Output:   out,
			Return:   *rec.EndNs,
			Metadata: rec.ID,
		}, true, nil

	default:
		return op, false, fmt.Errorf("unknown outcome %q", rec.Outcome)
	}
}

// str returns *p, or "" for null.
func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
