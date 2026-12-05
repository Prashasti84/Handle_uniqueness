package bloom

import (
	"context"
	"fmt"

	"handleuniq/internal/resp"
)

// Redis stores each shard as a Redis bitmap at "bf:{name}:v{version}:{shard}".
// A check is one BITFIELD command with K "GET u1 <offset>" ops (one round
// trip, one shard, so it works with Redis Cluster). An add is one BITFIELD with
// K "SET u1 <offset> 1" ops. Adds are idempotent, so replaying events is safe.
//
// Rebuilds write a new version and then flip "bf:{name}:active" (see design §8.5).
type Redis struct {
	p       Params
	c       *resp.Client
	name    string
	version int
}

func NewRedis(c *resp.Client, name string, version int, p Params) *Redis {
	return &Redis{p: p, c: c, name: name, version: version}
}

func (r *Redis) key(shard int) string {
	// {...} is a Redis Cluster hash tag: the whole shard lives on one node.
	return fmt.Sprintf("bf:%s:v%d:{%d}", r.name, r.version, shard)
}

func (r *Redis) Add(ctx context.Context, key string) error {
	var buf [32]uint64
	shard, offs := r.p.locate(key, buf[:0])
	args := make([]any, 0, 2+4*len(offs))
	args = append(args, "BITFIELD", r.key(shard))
	for _, o := range offs {
		args = append(args, "SET", "u1", o, 1)
	}
	_, err := r.c.Do(ctx, args...)
	return err
}

func (r *Redis) MayContain(ctx context.Context, key string) (bool, error) {
	var buf [32]uint64
	shard, offs := r.p.locate(key, buf[:0])
	args := make([]any, 0, 2+3*len(offs))
	args = append(args, "BITFIELD", r.key(shard))
	for _, o := range offs {
		args = append(args, "GET", "u1", o)
	}
	v, err := r.c.Do(ctx, args...)
	if err != nil {
		return false, err
	}
	bits, ok := v.([]any)
	if !ok || len(bits) != len(offs) {
		return false, fmt.Errorf("bloom: unexpected BITFIELD reply %T", v)
	}
	for _, b := range bits {
		if n, _ := b.(int64); n == 0 {
			return false, nil
		}
	}
	return true, nil
}
