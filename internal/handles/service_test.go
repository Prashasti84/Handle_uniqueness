package handles

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"handleuniq/internal/bloom"
	"handleuniq/internal/store"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTest(t *testing.T) (*Service, *store.Memory, *fakeClock) {
	t.Helper()
	clk := &fakeClock{t: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	mem := store.NewMemory()
	p := bloom.Plan(100_000, 0.001, 16, "test")
	svc := New(DefaultConfig(), Deps{
		Store: mem, Usernames: bloom.NewLocal(p), Emails: bloom.NewLocal(p), Clock: clk.Now,
	})
	if err := svc.WarmBloom(context.Background()); err != nil {
		t.Fatal(err)
	}
	return svc, mem, clk
}

// checkInvariants is the daily auditor from design §12: every handle points to
// an existing account, every account's handles point back, no key is shared.
func checkInvariants(t *testing.T, mem *store.Memory) {
	t.Helper()
	hs, as := mem.Snapshot()
	owner := map[string]string{}
	for id, a := range as {
		for _, k := range []string{a.UsernameKey, a.EmailKey} {
			h, ok := hs[k]
			if !ok || h.Status != store.Active || h.AccountID != id {
				t.Errorf("account %s: handle %s = %+v, want ACTIVE pointing back", id, k, h)
			}
			if prev, dup := owner[k]; dup {
				t.Errorf("DUPLICATE: %s owned by %s and %s", k, prev, id)
			}
			owner[k] = id
		}
	}
	for k, h := range hs {
		if _, ok := as[h.AccountID]; h.Status == store.Active && !ok {
			t.Errorf("orphan handle %s -> missing account %s", k, h.AccountID)
		}
	}
}

// Design §12 test: 1,000 concurrent signups for the same name, repeated many
// times, exactly one success each time. Different spellings of the same name
// race too.
func TestRaceSameUsername(t *testing.T) {
	svc, mem, _ := newTest(t)
	ctx := context.Background()
	for round := 0; round < 10; round++ {
		const n = 1000
		var wins, taken atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		base := fmt.Sprintf("alice%d", round)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				name := []string{base, "Alice" + base[5:], "ALICE" + base[5:], " " + base + " "}[i%4]
				<-start
				_, err := svc.Signup(ctx, SignupRequest{Username: name, Email: fmt.Sprintf("r%d_u%d@example.com", round, i)})
				switch {
				case err == nil:
					wins.Add(1)
				case errors.Is(err, ErrUsernameTaken):
					taken.Add(1)
				default:
					t.Error(err)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		if wins.Load() != 1 || taken.Load() != n-1 {
			t.Fatalf("round %d: wins=%d taken=%d, want 1 and %d", round, wins.Load(), taken.Load(), n-1)
		}
	}
	checkInvariants(t, mem)
}

// Many users fight over a small pool of usernames AND emails at once.
func TestRaceCrossKeys(t *testing.T) {
	svc, mem, _ := newTest(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	start := make(chan struct{})
	var created atomic.Int32
	for i := 0; i < 2000; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(i)))
			u := fmt.Sprintf("user%d", r.Intn(30))
			e := fmt.Sprintf("Mail.%d+tag%d@gmail.com", r.Intn(30), i) // dots and +tags collapse
			<-start
			_, err := svc.Signup(ctx, SignupRequest{Username: u, Email: e})
			if err == nil {
				created.Add(1)
			} else if !errors.Is(err, ErrUsernameTaken) && !errors.Is(err, ErrEmailTaken) {
				t.Error(err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if c := created.Load(); c == 0 || c > 30 {
		t.Fatalf("created %d accounts from 30 usernames / 30 emails", c)
	}
	t.Logf("created %d accounts, rejected %d", created.Load(), 2000-created.Load())
	checkInvariants(t, mem)
}

func TestEmailTakenWritesNothing(t *testing.T) {
	svc, mem, _ := newTest(t)
	ctx := context.Background()
	if _, err := svc.Signup(ctx, SignupRequest{Username: "first", Email: "shared@gmail.com"}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.Signup(ctx, SignupRequest{Username: "second", Email: "s.h.a.r.e.d+x@gmail.com"})
	if !errors.Is(err, ErrEmailTaken) {
		t.Fatalf("got %v, want email taken", err)
	}
	if r, _ := svc.CheckUsername(ctx, "second"); r.Status != Available {
		t.Fatalf("username was written by a failed signup: %s", r.Status)
	}
	checkInvariants(t, mem)
}

func TestUsernameTakenHasSuggestions(t *testing.T) {
	svc, _, _ := newTest(t)
	ctx := context.Background()
	svc.Signup(ctx, SignupRequest{Username: "popular", Email: "p1@example.com"})
	_, err := svc.Signup(ctx, SignupRequest{Username: "Popular", Email: "p2@example.com"})
	var te *TakenError
	if !errors.As(err, &te) || !errors.Is(err, ErrUsernameTaken) || len(te.Suggestions) == 0 {
		t.Fatalf("got %v (%+v)", err, te)
	}
	for _, s := range te.Suggestions {
		if r, _ := svc.CheckUsername(ctx, s); r.Status != Available {
			t.Errorf("suggestion %q is not available", s)
		}
	}
}

func TestIdempotentRetry(t *testing.T) {
	svc, mem, _ := newTest(t)
	ctx := context.Background()
	req := SignupRequest{SignupID: "sg_double_click", Username: "dora", Email: "dora@example.com"}
	a1, err := svc.Signup(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	a2, err := svc.Signup(ctx, req) // double click: same token
	if err != nil || a2.ID != a1.ID {
		t.Fatalf("retry: %v %v", a2, err)
	}
	req.Username = "someone_else"
	if _, err := svc.Signup(ctx, req); !errors.Is(err, ErrIdempotencyMismatch) {
		t.Fatalf("reused key with other data: %v", err)
	}
	if _, err := svc.Signup(ctx, SignupRequest{SignupID: "bad key!", Username: "x_y_z", Email: "x@y.com"}); !errors.Is(err, ErrBadSignupID) {
		t.Fatalf("bad key: %v", err)
	}
	checkInvariants(t, mem)
}

func TestDeleteQuarantinesFor30Days(t *testing.T) {
	svc, mem, clk := newTest(t)
	ctx := context.Background()
	a, err := svc.Signup(ctx, SignupRequest{Username: "leaver", Email: "leaver@example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.DeleteAccount(ctx, a.ID); err != nil {
		t.Fatal(err)
	}
	clk.Advance(29 * 24 * time.Hour)
	if _, err := svc.Signup(ctx, SignupRequest{Username: "leaver", Email: "new@example.com"}); !errors.Is(err, ErrUsernameTaken) {
		t.Fatalf("name reusable during quarantine: %v", err)
	}
	clk.Advance(2 * 24 * time.Hour) // past 30 days (and past every cache TTL)
	if r, _ := svc.CheckUsername(ctx, "leaver"); r.Status != Available {
		t.Fatalf("after quarantine: %+v", r)
	}
	if _, err := svc.Signup(ctx, SignupRequest{Username: "leaver", Email: "new@example.com"}); err != nil {
		t.Fatalf("after quarantine: %v", err)
	}
	checkInvariants(t, mem)
}

func TestCheckPathsAndCaching(t *testing.T) {
	svc, _, _ := newTest(t)
	ctx := context.Background()
	if r, _ := svc.CheckUsername(ctx, "fresh_name"); r.Status != Available || r.Source != "bloom" {
		t.Fatalf("free name should be answered by the Bloom filter: %+v", r)
	}
	if _, err := svc.Signup(ctx, SignupRequest{Username: "famous", Email: "f@example.com"}); err != nil {
		t.Fatal(err)
	}
	r, _ := svc.CheckUsername(ctx, "FAMOUS")
	if r.Status != Taken || r.Source != "local-cache" || len(r.Suggestions) == 0 {
		t.Fatalf("taken name: %+v", r)
	}
	if r, _ := svc.CheckEmail(ctx, "F@Example.com"); r.Status != Taken {
		t.Fatalf("email: %+v", r)
	}
	if r, _ := svc.CheckUsername(ctx, "no"); r.Status != Invalid {
		t.Fatalf("short name: %+v", r)
	}
}

// A taken name that the Bloom filter has not seen yet (e.g. stream lag) must
// still be found in the database, and "available" must never be cached.
func TestStaleBloomStillCorrect(t *testing.T) {
	svc, mem, _ := newTest(t)
	ctx := context.Background()
	// Another region wrote this account; our Bloom filter and caches never saw it.
	mem.CreateAccount(ctx, "sg_remote01", store.Account{ID: "acc_remote01", UsernameKey: "U#ghost", EmailKey: "E#g@x.com"}, 0)
	if r, _ := svc.CheckUsername(ctx, "ghost"); r.Status != Available || r.Source != "bloom" {
		t.Fatalf("expected an (optimistic) stale answer, got %+v", r)
	}
	if _, err := svc.Signup(ctx, SignupRequest{Username: "ghost", Email: "me@x.com"}); !errors.Is(err, ErrUsernameTaken) {
		t.Fatalf("the database must still reject it: %v", err)
	}
	if r, _ := svc.CheckUsername(ctx, "ghost"); r.Status != Taken {
		t.Fatalf("after the 409 the name is known taken: %+v", r)
	}
	checkInvariants(t, mem)
}
