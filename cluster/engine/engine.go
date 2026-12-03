// Package engine wraps the C++ storage engine (engine/include/shardline/c.h)
// for Go through cgo. Build the C library first: cluster/build-engine.sh.
package engine

/*
#cgo CFLAGS: -I${SRCDIR}/../../engine/include
#cgo LDFLAGS: -lshardline_c -lshardline_engine
#cgo linux LDFLAGS: -luring -lstdc++ -lm
#cgo darwin LDFLAGS: -lc++
#include <stdlib.h>
#include "shardline/c.h"
*/
import "C"

import (
	"encoding/binary"
	"errors"
	"sync"
	"unsafe"
)

// ErrClosed is returned for any call after Close.
var ErrClosed = errors.New("engine: database is closed")

// DB is one engine instance (one directory). Safe for concurrent use; Close
// waits for calls in progress and makes later calls fail with ErrClosed.
type DB struct {
	mu sync.RWMutex
	p  *C.shardline_db
}

// KV is one key-value pair returned by Scan.
type KV struct{ Key, Value []byte }

// Partial is a pushed-down aggregate over part of the key space.
type Partial struct {
	Count, Numeric, Skipped uint64
	Sum, Min, Max           int64
	BytesScanned            uint64
}

func takeErr(e *C.char) error {
	if e == nil {
		return errors.New("engine: unknown error")
	}
	defer C.shardline_free(unsafe.Pointer(e))
	return errors.New("engine: " + C.GoString(e))
}

// ptr returns a C view of b without copying; C never keeps it.
func ptr(b []byte) *C.char {
	if len(b) == 0 {
		return nil
	}
	return (*C.char)(unsafe.Pointer(&b[0]))
}

// Open opens (or creates) the database in dir. memtableBytes 0 = default.
func Open(dir, backend string, sync bool, memtableBytes int) (*DB, error) {
	cdir, cbackend := C.CString(dir), C.CString(backend)
	defer C.free(unsafe.Pointer(cdir))
	defer C.free(unsafe.Pointer(cbackend))
	s := C.int(0)
	if sync {
		s = 1
	}
	var cerr *C.char
	p := C.shardline_open(cdir, cbackend, s, C.size_t(memtableBytes), &cerr)
	if p == nil {
		return nil, takeErr(cerr)
	}
	return &DB{p: p}, nil
}

// Close flushes nothing extra (the WAL already holds every write) and frees
// the engine. Safe to call more than once.
func (d *DB) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.p != nil {
		C.shardline_close(d.p)
		d.p = nil
	}
}

func (d *DB) Put(key, value []byte) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.p == nil {
		return ErrClosed
	}
	var cerr *C.char
	if C.shardline_put(d.p, ptr(key), C.size_t(len(key)), ptr(value), C.size_t(len(value)), &cerr) != 0 {
		return takeErr(cerr)
	}
	return nil
}

func (d *DB) Delete(key []byte) error {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.p == nil {
		return ErrClosed
	}
	var cerr *C.char
	if C.shardline_delete(d.p, ptr(key), C.size_t(len(key)), &cerr) != 0 {
		return takeErr(cerr)
	}
	return nil
}

// Get returns (value, true, nil), or (nil, false, nil) if the key is absent.
func (d *DB) Get(key []byte) ([]byte, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.p == nil {
		return nil, false, ErrClosed
	}
	var val *C.char
	var vlen C.size_t
	var cerr *C.char
	switch C.shardline_get(d.p, ptr(key), C.size_t(len(key)), &val, &vlen, &cerr) {
	case 0:
		defer C.shardline_free(unsafe.Pointer(val))
		return C.GoBytes(unsafe.Pointer(val), C.int(vlen)), true, nil
	case 1:
		return nil, false, nil
	default:
		return nil, false, takeErr(cerr)
	}
}

// Scan returns live pairs in [start, end) (empty end = no bound), at most
// limit of them (0 = all); more is true if the limit cut the range short.
func (d *DB) Scan(start, end []byte, limit int) (pairs []KV, more bool, err error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.p == nil {
		return nil, false, ErrClosed
	}
	var buf *C.char
	var blen C.size_t
	var cmore C.int
	var cerr *C.char
	if C.shardline_scan(d.p, ptr(start), C.size_t(len(start)), ptr(end), C.size_t(len(end)),
		C.size_t(limit), &buf, &blen, &cmore, &cerr) != 0 {
		return nil, false, takeErr(cerr)
	}
	defer C.shardline_free(unsafe.Pointer(buf))
	raw := C.GoBytes(unsafe.Pointer(buf), C.int(blen))
	for len(raw) > 0 {
		if len(raw) < 8 {
			return nil, false, errors.New("engine: malformed scan buffer")
		}
		kl, vl := binary.LittleEndian.Uint32(raw), binary.LittleEndian.Uint32(raw[4:])
		raw = raw[8:]
		if uint64(len(raw)) < uint64(kl)+uint64(vl) {
			return nil, false, errors.New("engine: malformed scan buffer")
		}
		pairs = append(pairs, KV{Key: raw[:kl:kl], Value: raw[kl : kl+vl : kl+vl]})
		raw = raw[kl+vl:]
	}
	return pairs, cmore != 0, nil
}

// Aggregate runs next to the data over [start, end), keys with prefix.
func (d *DB) Aggregate(start, end, prefix []byte) (Partial, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.p == nil {
		return Partial{}, ErrClosed
	}
	var count, numeric, skipped, scanned C.uint64_t
	var sum, mn, mx C.int64_t
	var cerr *C.char
	if C.shardline_aggregate(d.p, ptr(start), C.size_t(len(start)), ptr(end), C.size_t(len(end)),
		ptr(prefix), C.size_t(len(prefix)), &count, &numeric, &skipped, &sum, &mn, &mx, &scanned, &cerr) != 0 {
		return Partial{}, takeErr(cerr)
	}
	return Partial{Count: uint64(count), Numeric: uint64(numeric), Skipped: uint64(skipped),
		Sum: int64(sum), Min: int64(mn), Max: int64(mx), BytesScanned: uint64(scanned)}, nil
}

// Stats are the engine's counters since it was opened.
type Stats struct {
	Writes, WalAppends, WalSyncs, Flushes, Compactions, WriteStalls uint64
	UserBytes, FlushBytes, CompactionBytes                          uint64
	CacheHits, CacheMisses, BloomSkips                              uint64
	SSTables, MemtableEntries                                       uint64
}

func (d *DB) Stats() (Stats, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.p == nil {
		return Stats{}, ErrClosed
	}
	var c C.shardline_stats
	C.shardline_get_stats(d.p, &c)
	return Stats{
		Writes: uint64(c.writes), WalAppends: uint64(c.wal_appends), WalSyncs: uint64(c.wal_syncs),
		Flushes: uint64(c.flushes), Compactions: uint64(c.compactions), WriteStalls: uint64(c.write_stalls),
		UserBytes: uint64(c.user_bytes), FlushBytes: uint64(c.flush_bytes), CompactionBytes: uint64(c.compaction_bytes),
		CacheHits: uint64(c.block_cache_hits), CacheMisses: uint64(c.block_cache_misses), BloomSkips: uint64(c.bloom_skips),
		SSTables: uint64(c.sstables), MemtableEntries: uint64(c.memtable_entries),
	}, nil
}
