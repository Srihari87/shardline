package shardmap

import (
	"bytes"
	"testing"

	"github.com/Srihari87/shardline/cluster/kvpb"
)

func testMap(t *testing.T) *kvpb.ShardMap {
	m, err := New(1, []string{"a", "b"}, [][]byte{[]byte("g"), []byte("p")})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestLookupAndOverlapping(t *testing.T) {
	m := testMap(t)
	for key, want := range map[string]uint32{"": 0, "a": 0, "f~": 0, "g": 1, "o": 1, "p": 2, "zzz": 2} {
		if got := Lookup(m, []byte(key)).Id; got != want {
			t.Errorf("Lookup(%q) = %d, want %d", key, got, want)
		}
	}
	ids := func(ss []*kvpb.Shard) (out []uint32) {
		for _, s := range ss {
			out = append(out, s.Id)
		}
		return
	}
	for _, c := range []struct {
		start, end string
		want       []uint32
	}{{"", "", []uint32{0, 1, 2}}, {"h", "i", []uint32{1}}, {"a", "g", []uint32{0}}, {"a", "g\x00", []uint32{0, 1}}, {"q", "", []uint32{2}}} {
		if got := ids(Overlapping(m, []byte(c.start), []byte(c.end))); !equal(got, c.want) {
			t.Errorf("Overlapping(%q,%q) = %v, want %v", c.start, c.end, got, c.want)
		}
	}
}

func TestValidateRejectsBadMaps(t *testing.T) {
	bad := []*kvpb.ShardMap{
		nil,
		{},
		{Shards: []*kvpb.Shard{{Id: 0, Start: []byte("a"), Node: "n"}}},                                                                                                 // doesn't start at ""
		{Shards: []*kvpb.Shard{{Id: 0, End: []byte("m"), Node: "n"}}},                                                                                                   // last has an end
		{Shards: []*kvpb.Shard{{Id: 0, End: []byte("m"), Node: "n"}, {Id: 1, Start: []byte("n"), Node: "n"}}},                                                           // gap
		{Shards: []*kvpb.Shard{{Id: 0, End: []byte("m"), Node: "n"}, {Id: 0, Start: []byte("m"), Node: "n"}}},                                                           // duplicate id
		{Shards: []*kvpb.Shard{{Id: 0, End: []byte("m")}, {Id: 1, Start: []byte("m"), Node: "n"}}},                                                                      // no node
		{Shards: []*kvpb.Shard{{Id: 0, End: []byte("m"), Node: "n"}, {Id: 1, Start: []byte("m"), End: []byte("c"), Node: "n"}, {Id: 2, Start: []byte("c"), Node: "n"}}}, // inverted
	}
	for i, m := range bad {
		if Validate(m) == nil {
			t.Errorf("map %d: expected an error", i)
		}
	}
}

// Every key belongs to exactly one shard, the one Lookup returns, and Clip
// keeps a range inside it.
func FuzzLookupCoversEveryKeyOnce(f *testing.F) {
	f.Add([]byte("g"), []byte("p"), []byte("k"))
	f.Add([]byte("\x00"), []byte("\xff"), []byte(""))
	f.Fuzz(func(t *testing.T, s1, s2, key []byte) {
		if len(s1) == 0 || bytes.Compare(s1, s2) >= 0 {
			return
		}
		m, err := New(1, []string{"n"}, [][]byte{s1, s2})
		if err != nil {
			t.Fatal(err)
		}
		owners := 0
		for _, s := range m.Shards {
			if Contains(s, key) {
				owners++
				if Lookup(m, key) != s {
					t.Fatalf("Lookup disagrees with Contains for %q", key)
				}
			}
		}
		if owners != 1 {
			t.Fatalf("key %q owned by %d shards", key, owners)
		}
		for _, s := range Overlapping(m, key, nil) {
			cs, ce := Clip(s, key, nil)
			if !Contains(s, cs) && !(len(ce) != 0 && bytes.Equal(cs, ce)) {
				t.Fatalf("clipped start %q outside shard %d", cs, s.Id)
			}
		}
	})
}

func equal(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
