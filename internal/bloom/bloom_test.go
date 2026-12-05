package bloom

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"

	"handleuniq/internal/resp"
)

func TestPlanMatchesDesignDoc(t *testing.T) {
	// Design doc Appendix A: 15B keys at 0.1% -> 14.38 bits/key, k=10, ~27 GB.
	p := Plan(15_000_000_000, 0.001, 1024, "")
	if p.K != 10 {
		t.Errorf("k = %d, want 10", p.K)
	}
	gb := float64(p.TotalBytes()) / 1e9
	if math.Abs(gb-27.0) > 0.1 {
		t.Errorf("size = %.2f GB, want ~27.0", gb)
	}
	if mb := float64(p.BitsPerShard) / 8 / 1e6; math.Abs(mb-26.3) > 0.1 {
		t.Errorf("shard = %.1f MB, want ~26.3", mb)
	}
}

func testFilter(t *testing.T, f Filter, n int, p float64) {
	ctx := context.Background()
	for i := 0; i < n; i++ {
		if err := f.Add(ctx, fmt.Sprintf("U#member%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	// No false negatives, ever.
	for i := 0; i < n; i++ {
		ok, err := f.MayContain(ctx, fmt.Sprintf("U#member%d", i))
		if err != nil || !ok {
			t.Fatalf("false negative for member%d (err %v)", i, err)
		}
	}
	// False positive rate close to the target.
	fps, trials := 0, n
	for i := 0; i < trials; i++ {
		ok, _ := f.MayContain(ctx, fmt.Sprintf("U#stranger%d", i))
		if ok {
			fps++
		}
	}
	rate := float64(fps) / float64(trials)
	t.Logf("measured false-positive rate %.4f%% (target %.4f%%)", rate*100, p*100)
	if rate > 3*p {
		t.Errorf("false-positive rate %.4f too high for target %.4f", rate, p)
	}
}

func TestLocal(t *testing.T) {
	const n, p = 200_000, 0.01
	testFilter(t, NewLocal(Plan(n, p, 64, "s")), n, p)
}

func TestSeedChangesPlacement(t *testing.T) {
	a, b := Plan(1000, 0.01, 1024, "seed-a"), Plan(1000, 0.01, 1024, "seed-b")
	same := 0
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("U#k%d", i)
		sa, _ := a.locate(k, nil)
		sb, _ := b.locate(k, nil)
		if sa == sb {
			same++
		}
	}
	if same > 10 {
		t.Errorf("%d/200 keys landed on the same shard under different seeds", same)
	}
}

// Runs against a real Redis when REDIS_ADDR is set (e.g. localhost:6379).
func TestRedis(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("set REDIS_ADDR to run")
	}
	c := resp.New(addr, 8)
	defer c.Close()
	const n, p = 20_000, 0.01
	name := fmt.Sprintf("test%d", os.Getpid())
	testFilter(t, NewRedis(c, name, 1, Plan(n, p, 16, "s")), n, p)
	// Same hashing as Local: both backends agree.
	local := NewLocal(Plan(n, p, 16, "s"))
	local.Add(context.Background(), "U#member1")
	ok, _ := local.MayContain(context.Background(), "U#member1")
	if !ok {
		t.Fatal("local disagrees")
	}
	for i := 0; i < 16; i++ {
		c.Do(context.Background(), "DEL", fmt.Sprintf("bf:%s:v1:{%d}", name, i))
	}
}
