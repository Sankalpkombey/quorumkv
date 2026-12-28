package main

import (
	"math"
	"strings"
	"testing"
)

// The two fixtures (D21) load with the counts we know they hold.
func TestLoadFixtures(t *testing.T) {
	cases := []struct {
		path                       string
		ops, kept, unknown, failed int
	}{
		{"testdata/stale-read.jsonl", 18, 16, 0, 2},
		{"testdata/kill-two.jsonl.gz", 25330, 25309, 19, 21},
	}
	for _, c := range cases {
		ops, st, err := LoadHistory(c.path)
		if err != nil {
			t.Fatalf("%s: %v", c.path, err)
		}
		if st.Ops != c.ops || len(ops) != c.kept || st.Unknown != c.unknown || st.DroppedFailed != c.failed {
			t.Errorf("%s: got ops=%d kept=%d unknown=%d failed=%d, want %d/%d/%d/%d",
				c.path, st.Ops, len(ops), st.Unknown, st.DroppedFailed, c.ops, c.kept, c.unknown, c.failed)
		}
	}
}

// One record of each kind turns into the right operation.
func TestParseKinds(t *testing.T) {
	h := `{"type":"op","id":"c1:1","client":"c1","f":"put","key":"k","value":"v1","start_ns":10,"end_ns":20,"outcome":"ok","result":"ok","status":"OK"}
{"type":"op","id":"c2:1","client":"c2","f":"get","key":"k","start_ns":30,"end_ns":40,"outcome":"ok","result":"v1","status":"OK"}
{"type":"op","id":"c1:2","client":"c1","f":"cas","key":"k","value":"v2","expected":"v1","expect_absent":false,"start_ns":50,"end_ns":null,"outcome":"unknown","result":null,"status":"UNAVAILABLE"}
{"type":"op","id":"c2:2","client":"c2","f":"get","key":"k","start_ns":60,"end_ns":70,"outcome":"failed","result":null,"status":"UNAVAILABLE"}
{"type":"op","id":"c3:1","client":"c3","f":"cas","key":"k","value":"v3","expected":"x","start_ns":80,"end_ns":90,"outcome":"ok","result":"cas_failed","status":"NOT_FOUND"}
{"type":"note","text":"ignored"}
`
	ops, st, err := parseHistory(strings.NewReader(h), "test")
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 4 || st.DroppedFailed != 1 || st.Unknown != 1 {
		t.Fatalf("got %d ops, stats %+v", len(ops), st)
	}
	if got := ops[1].Output.(Output); got.Status != "OK" || got.Value != "v1" {
		t.Errorf("get output = %+v", got)
	}
	open := ops[2]
	if !open.Output.(Output).Unknown || open.Return != math.MaxInt64 || open.Input.(Input).Expected != "v1" {
		t.Errorf("unknown cas = %+v", open)
	}
	if got := ops[3].Output.(Output).Status; got != "NOT_FOUND" {
		t.Errorf("cas status = %q, want NOT_FOUND (status, not result, per D22)", got)
	}
	if ops[0].ClientId != ops[2].ClientId || ops[0].ClientId == ops[1].ClientId {
		t.Errorf("client ids not stable: %d %d %d", ops[0].ClientId, ops[1].ClientId, ops[2].ClientId)
	}
}

// Records that break D18 are errors, not silently checked.
func TestParseRejects(t *testing.T) {
	bad := map[string]string{
		"unknown write with end": `{"type":"op","f":"put","key":"k","value":"v","start_ns":1,"end_ns":2,"outcome":"unknown"}`,
		"ok without end":         `{"type":"op","f":"put","key":"k","value":"v","start_ns":1,"outcome":"ok","status":"OK"}`,
		"get OK without result":  `{"type":"op","f":"get","key":"k","start_ns":1,"end_ns":2,"outcome":"ok","status":"OK"}`,
		"bad outcome":            `{"type":"op","f":"get","key":"k","start_ns":1,"end_ns":2,"outcome":"fail"}`,
	}
	for name, line := range bad {
		if _, _, err := parseHistory(strings.NewReader(line), "test"); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
