package shard

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Expected shards were computed with an independent Python FNV-1a. The first
// three hashes are the published FNV-1a 32-bit test vectors ("" = 0x811c9dc5,
// "a" = 0xe40c292c, "foobar" = 0xbf9cf968). If this test fails, keys would
// move to other shards: the hash must never change.
func TestOfIsFNV1aMod8(t *testing.T) {
	cases := map[string]int{
		"":        5,
		"a":       4,
		"foobar":  0,
		"k1":      1,
		"user:42": 2,
		"hello":   3,
	}
	for key, want := range cases {
		if got := Of(key); got != want {
			t.Errorf("Of(%q) = %d, want %d", key, got, want)
		}
	}
}

func writeMap(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "shards.json")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

const validMap = `{
  "shards": {"0": "A", "1": "A", "2": "A", "3": "A", "4": "B", "5": "B", "6": "B", "7": "B"},
  "groups": {
    "A": {"a1": "a1:50051", "a2": "a2:50051", "a3": "a3:50051"},
    "B": {"b1": "b1:50051", "b2": "b2:50051", "b3": "b3:50051"}
  }
}`

func TestLoadValid(t *testing.T) {
	m, err := Load(writeMap(t, validMap))
	if err != nil {
		t.Fatal(err)
	}
	if n, g := m.GroupOf("foobar"); n != 0 || g != "A" {
		t.Errorf("GroupOf(foobar) = %d %q, want 0 A", n, g)
	}
	if n, g := m.GroupOf("a"); n != 4 || g != "B" {
		t.Errorf("GroupOf(a) = %d %q, want 4 B", n, g)
	}
	if got := m.Nodes("B")["b2"]; got != "b2:50051" {
		t.Errorf("Nodes(B)[b2] = %q", got)
	}
	if gs := strings.Join(m.Groups(), ","); gs != "A,B" {
		t.Errorf("Groups() = %s", gs)
	}
}

func TestLoadRejectsBadMaps(t *testing.T) {
	cases := map[string]string{
		"missing shard": `{"shards": {"0":"A","1":"A","2":"A","3":"A","4":"A","5":"A","6":"A"},
			"groups": {"A": {"a1": "a1:50051"}}}`,
		"shard out of range": `{"shards": {"0":"A","1":"A","2":"A","3":"A","4":"A","5":"A","6":"A","7":"A","8":"A"},
			"groups": {"A": {"a1": "a1:50051"}}}`,
		"unknown group": `{"shards": {"0":"A","1":"A","2":"A","3":"A","4":"B","5":"B","6":"B","7":"B"},
			"groups": {"A": {"a1": "a1:50051"}}}`,
		"not json": `{`,
	}
	for name, body := range cases {
		if _, err := Load(writeMap(t, body)); err == nil {
			t.Errorf("%s: Load succeeded, want an error", name)
		}
	}
}
