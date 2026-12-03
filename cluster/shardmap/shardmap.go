// Package shardmap routes keys to shards by key range.
//
// A map is a sorted list of shards covering the whole key space without gaps
// or overlaps: shard i owns [start_i, start_{i+1}), the first starts at the
// empty key and the last has an empty (unbounded) end. Range partitioning
// keeps range scans on few shards; hashing would spread every scan across all
// of them.
package shardmap

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/Srihari87/shardline/cluster/kvpb"
	"google.golang.org/protobuf/proto"
)

// Validate checks that m covers the key space exactly once.
func Validate(m *kvpb.ShardMap) error {
	if m == nil || len(m.Shards) == 0 {
		return errors.New("shard map: no shards")
	}
	ids := map[uint32]bool{}
	for i, s := range m.Shards {
		if ids[s.Id] {
			return fmt.Errorf("shard map: duplicate shard id %d", s.Id)
		}
		ids[s.Id] = true
		if s.Node == "" {
			return fmt.Errorf("shard map: shard %d has no node", s.Id)
		}
		if i == 0 && len(s.Start) != 0 {
			return errors.New("shard map: first shard must start at the empty key")
		}
		last := i == len(m.Shards)-1
		if last && len(s.End) != 0 {
			return errors.New("shard map: last shard must have an empty end")
		}
		if !last {
			if len(s.End) == 0 || bytes.Compare(s.Start, s.End) >= 0 {
				return fmt.Errorf("shard map: shard %d has an empty or inverted range", s.Id)
			}
			if !bytes.Equal(s.End, m.Shards[i+1].Start) {
				return fmt.Errorf("shard map: gap or overlap after shard %d", s.Id)
			}
		}
	}
	return nil
}

// Contains reports whether key is in [s.Start, s.End).
func Contains(s *kvpb.Shard, key []byte) bool {
	return bytes.Compare(key, s.Start) >= 0 && (len(s.End) == 0 || bytes.Compare(key, s.End) < 0)
}

// Lookup returns the shard owning key (m must be valid).
func Lookup(m *kvpb.ShardMap, key []byte) *kvpb.Shard {
	i := sort.Search(len(m.Shards), func(i int) bool {
		e := m.Shards[i].End
		return len(e) == 0 || bytes.Compare(key, e) < 0
	})
	return m.Shards[i]
}

// Overlapping returns, in key order, the shards that hold part of [start,
// end) (empty end = unbounded).
func Overlapping(m *kvpb.ShardMap, start, end []byte) []*kvpb.Shard {
	var out []*kvpb.Shard
	for _, s := range m.Shards {
		if len(s.End) != 0 && bytes.Compare(s.End, start) <= 0 {
			continue // shard ends before the range
		}
		if len(end) != 0 && bytes.Compare(s.Start, end) >= 0 {
			break // shard starts after the range
		}
		out = append(out, s)
	}
	return out
}

// Clip intersects [start, end) with the shard's range.
func Clip(s *kvpb.Shard, start, end []byte) (cs, ce []byte) {
	cs, ce = start, end
	if bytes.Compare(s.Start, cs) > 0 {
		cs = s.Start
	}
	if len(s.End) != 0 && (len(ce) == 0 || bytes.Compare(s.End, ce) < 0) {
		ce = s.End
	}
	return cs, ce
}

// New builds a map whose shard i starts at splits[i-1], assigned round-robin
// to nodes.
func New(version uint64, nodes []string, splits [][]byte) (*kvpb.ShardMap, error) {
	if len(nodes) == 0 {
		return nil, errors.New("shard map: no nodes")
	}
	m := &kvpb.ShardMap{Version: version}
	bounds := append([][]byte{nil}, splits...)
	for i := range bounds {
		s := &kvpb.Shard{Id: uint32(i), Start: bounds[i], Node: nodes[i%len(nodes)]}
		if i+1 < len(bounds) {
			s.End = bounds[i+1]
		}
		m.Shards = append(m.Shards, s)
	}
	return m, Validate(m)
}

// Clone returns a deep copy.
func Clone(m *kvpb.ShardMap) *kvpb.ShardMap { return proto.Clone(m).(*kvpb.ShardMap) }
