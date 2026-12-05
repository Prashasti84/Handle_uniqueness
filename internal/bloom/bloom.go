// Package bloom implements a sharded Bloom filter.
//
// A Bloom filter answers "definitely not present" or "maybe present". It never
// gives a false negative, so a "not present" answer lets the availability check
// skip the database entirely. A "maybe" costs one extra database read.
//
// Two backends share the same hashing so they are interchangeable:
//   - Local: in-process bit arrays (single node, tests, demos)
//   - Redis: one Redis bitmap per shard, read and written with BITFIELD so a
//     check is a single round trip. Works on any Redis 3.2+ (no module needed).
package bloom

import (
	"context"
	"encoding/binary"
	"hash/fnv"
	"math"
	"sync/atomic"
)

// Filter is the interface the service depends on.
type Filter interface {
	Add(ctx context.Context, key string) error
	MayContain(ctx context.Context, key string) (bool, error)
}

// Params describes the filter geometry.
type Params struct {
	Shards       int    // number of independent sub-filters
	BitsPerShard uint64 // m per shard
	K            int    // hash functions
	Seed         string // secret seed so attackers cannot aim keys at one shard
}

// Plan returns optimal parameters for n expected keys at false-positive rate p.
//
//	bits per key b = -ln(p) / (ln 2)^2      (p = 0.1% -> 14.38)
//	hashes      k = b * ln 2                (p = 0.1% -> 10)
func Plan(n uint64, p float64, shards int, seed string) Params {
	if shards < 1 {
		shards = 1
	}
	b := -math.Log(p) / (math.Ln2 * math.Ln2)
	perShard := uint64(math.Ceil(float64(n) / float64(shards) * b))
	if perShard < 64 {
		perShard = 64
	}
	k := int(math.Round(b * math.Ln2))
	if k < 1 {
		k = 1
	}
	return Params{Shards: shards, BitsPerShard: perShard, K: k, Seed: seed}
}

// TotalBytes is the memory the filter needs across all shards.
func (p Params) TotalBytes() uint64 { return uint64(p.Shards) * p.BitsPerShard / 8 }

// locate returns the shard and the K bit offsets for a key, using
// Kirsch-Mitzenmacher double hashing: g_i = h1 + i*h2 (mod m).
func (p Params) locate(key string, offs []uint64) (shard int, _ []uint64) {
	h := fnv.New128a()
	h.Write([]byte(p.Seed))
	h.Write([]byte{0})
	h.Write([]byte(key))
	sum := h.Sum(nil)
	h1 := binary.BigEndian.Uint64(sum[:8])
	h2 := binary.BigEndian.Uint64(sum[8:]) | 1 // odd, so it never collapses to h1

	s := fnv.New64a()
	s.Write([]byte(key))
	s.Write([]byte{0})
	s.Write([]byte(p.Seed))
	shard = int(s.Sum64() % uint64(p.Shards))

	offs = offs[:0]
	for i := 0; i < p.K; i++ {
		offs = append(offs, (h1+uint64(i)*h2)%p.BitsPerShard)
	}
	return shard, offs
}

// Local is an in-process, lock-free sharded Bloom filter.
type Local struct {
	p      Params
	shards [][]uint64
	adds   atomic.Int64
}

func NewLocal(p Params) *Local {
	l := &Local{p: p, shards: make([][]uint64, p.Shards)}
	words := (p.BitsPerShard + 63) / 64
	for i := range l.shards {
		l.shards[i] = make([]uint64, words)
	}
	return l
}

func (l *Local) Add(_ context.Context, key string) error {
	var buf [32]uint64
	shard, offs := l.p.locate(key, buf[:0])
	bits := l.shards[shard]
	for _, o := range offs {
		w, mask := &bits[o/64], uint64(1)<<(o%64)
		for {
			old := atomic.LoadUint64(w)
			if old&mask != 0 || atomic.CompareAndSwapUint64(w, old, old|mask) {
				break
			}
		}
	}
	l.adds.Add(1)
	return nil
}

func (l *Local) MayContain(_ context.Context, key string) (bool, error) {
	var buf [32]uint64
	shard, offs := l.p.locate(key, buf[:0])
	bits := l.shards[shard]
	for _, o := range offs {
		if atomic.LoadUint64(&bits[o/64])&(uint64(1)<<(o%64)) == 0 {
			return false, nil
		}
	}
	return true, nil
}

// Adds returns how many Add calls were made (approximate key count).
func (l *Local) Adds() int64 { return l.adds.Load() }
