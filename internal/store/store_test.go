package store

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// AWS Signature V4 test suite vector "get-vanilla".
func TestSignV4KnownVector(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://example.amazonaws.com/", nil)
	now, _ := time.Parse("20060102T150405Z", "20150830T123600Z")
	signV4(req, nil, Credentials{
		AccessKeyID:     "AKIDEXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
	}, "us-east-1", "service", now)
	want := "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, " +
		"SignedHeaders=host;x-amz-date, " +
		"Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// stores returns every Store implementation to run the contract against.
// Set DYNAMO_ENDPOINT (e.g. http://localhost:8000) to include DynamoDB.
func stores(t *testing.T) map[string]Store {
	out := map[string]Store{"memory": NewMemory()}
	if ep := os.Getenv("DYNAMO_ENDPOINT"); ep != "" {
		d := NewDynamoFromEnv(ep, "us-east-1", fmt.Sprintf("t%d_", time.Now().UnixNano()))
		if d.Creds.AccessKeyID == "" {
			d.Creds = Credentials{AccessKeyID: "test", SecretAccessKey: "test"}
		}
		if err := d.CreateTables(context.Background()); err != nil {
			t.Fatalf("create tables: %v", err)
		}
		out["dynamodb"] = d
	}
	return out
}

func acct(id, user, email string) Account {
	return Account{ID: id, SignupID: "sg_" + id, Username: user, UsernameKey: "U#" + user,
		Email: email, EmailKey: "E#" + email, CreatedAt: 1}
}

func TestStoreContract(t *testing.T) {
	for name, st := range stores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Now().Unix()

			if h, err := st.GetHandle(ctx, "U#nobody", true); err != nil || h != nil {
				t.Fatalf("missing key: %v %v", h, err)
			}
			a := acct("a1", "alice", "alice@x.com")
			must(t, st.CreateAccount(ctx, "sg_a1", a, now))

			h, _ := st.GetHandle(ctx, "U#alice", true)
			if h == nil || h.Status != Active || h.AccountID != "a1" {
				t.Fatalf("username handle: %+v", h)
			}
			if got, _ := st.GetAccount(ctx, "a1"); got == nil || got.EmailKey != "E#alice@x.com" {
				t.Fatalf("account: %+v", got)
			}

			// Same signup again (after the token window): conditions fail in item order.
			if err := st.CreateAccount(ctx, "sg_a1_retry", a, now); !errors.Is(err, ErrUsernameTaken) {
				t.Fatalf("replay: %v", err)
			}
			// Account id reused with fresh names.
			if err := st.CreateAccount(ctx, "sg_a1_other", acct("a1", "fresh", "fresh@x.com"), now); !errors.Is(err, ErrAccountExists) {
				t.Fatalf("account exists: %v", err)
			}
			if h, _ := st.GetHandle(ctx, "U#fresh", true); h != nil {
				t.Fatalf("partial write left U#fresh")
			}

			// Username taken (reported first even if the email is taken too).
			if err := st.CreateAccount(ctx, "sg_b", acct("b", "alice", "alice@x.com"), now); !errors.Is(err, ErrUsernameTaken) {
				t.Fatalf("want username taken, got %v", err)
			}
			// Email taken: and NOTHING was written for "bob" (all-or-nothing).
			if err := st.CreateAccount(ctx, "sg_c", acct("c", "bob", "alice@x.com"), now); !errors.Is(err, ErrEmailTaken) {
				t.Fatalf("want email taken, got %v", err)
			}
			if h, _ := st.GetHandle(ctx, "U#bob", true); h != nil {
				t.Fatalf("partial write left U#bob: %+v", h)
			}
			if got, _ := st.GetAccount(ctx, "c"); got != nil {
				t.Fatalf("partial write left account c")
			}

			// Delete -> quarantined (still taken) -> reusable after releaseAt.
			release := now + 100
			must(t, st.DeleteAccount(ctx, a, release))
			if got, _ := st.GetAccount(ctx, "a1"); got != nil {
				t.Fatal("account not deleted")
			}
			h, _ = st.GetHandle(ctx, "U#alice", true)
			if h == nil || h.Status != Quarantined || h.ReleaseAt != release || !h.TakenAt(now) {
				t.Fatalf("quarantine: %+v", h)
			}
			if err := st.CreateAccount(ctx, "sg_d", acct("d", "alice", "d@x.com"), now+50); !errors.Is(err, ErrUsernameTaken) {
				t.Fatalf("reuse during quarantine: %v", err)
			}
			must(t, st.CreateAccount(ctx, "sg_e", acct("e", "alice", "e@x.com"), release+1))
			if err := st.DeleteAccount(ctx, a, release); !errors.Is(err, ErrNotFound) {
				t.Fatalf("double delete: %v", err)
			}

			seen := map[string]bool{}
			must(t, st.ScanHandleKeys(ctx, func(k string) error { seen[k] = true; return nil }))
			if !seen["U#alice"] || !seen["E#e@x.com"] || seen["U#bob"] {
				t.Fatalf("scan: %v", seen)
			}
		})
	}
}

// The core guarantee: N concurrent signups for one username, exactly one winner.
func TestStoreConcurrentSignup(t *testing.T) {
	for name, st := range stores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			rounds, n := 50, 64
			if name == "dynamodb" {
				rounds, n = 5, 32
			}
			for r := 0; r < rounds; r++ {
				user := fmt.Sprintf("hot%d", r)
				var wins atomic.Int32
				var wg sync.WaitGroup
				start := make(chan struct{})
				for i := 0; i < n; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						id := fmt.Sprintf("r%d_%d", r, i)
						<-start
						for {
							err := st.CreateAccount(ctx, "sg_"+id, acct(id, user, id+"@x.com"), time.Now().Unix())
							switch {
							case err == nil:
								wins.Add(1)
							case errors.Is(err, ErrConflict):
								continue // retry, as the service does
							case !errors.Is(err, ErrUsernameTaken):
								t.Error(err)
							}
							return
						}
					}(i)
				}
				close(start)
				wg.Wait()
				if w := wins.Load(); w != 1 {
					t.Fatalf("round %d: %d winners, want exactly 1", r, w)
				}
			}
		})
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
