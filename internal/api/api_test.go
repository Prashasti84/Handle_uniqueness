package api

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"handleuniq/internal/bloom"
	"handleuniq/internal/handles"
	"handleuniq/internal/store"
)

func newServer(t *testing.T, rateLimit bool) *httptest.Server {
	p := bloom.Plan(10_000, 0.001, 8, "t")
	svc := handles.New(handles.DefaultConfig(), handles.Deps{
		Store: store.NewMemory(), Usernames: bloom.NewLocal(p), Emails: bloom.NewLocal(p),
	})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ts := httptest.NewServer(New(svc, log, rateLimit).Handler())
	t.Cleanup(ts.Close)
	return ts
}

func do(t *testing.T, method, url, body string, hdr map[string]string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out
}

func TestSignupFlow(t *testing.T) {
	ts := newServer(t, false)
	code, out := do(t, "GET", ts.URL+"/v1/usernames/Alice.Dev/availability", "", nil)
	if code != 200 || out["status"] != "available" {
		t.Fatalf("check: %d %v", code, out)
	}
	key := map[string]string{"Idempotency-Key": "sg_test_0001"}
	body := `{"username":"Alice.Dev","email":"alice@gmail.com"}`
	code, out = do(t, "POST", ts.URL+"/v1/accounts", body, key)
	if code != 201 || out["accountId"] != "acc_test_0001" {
		t.Fatalf("signup: %d %v", code, out)
	}
	code, out = do(t, "POST", ts.URL+"/v1/accounts", body, key) // double click
	if code != 201 || out["accountId"] != "acc_test_0001" {
		t.Fatalf("idempotent retry: %d %v", code, out)
	}
	code, out = do(t, "POST", ts.URL+"/v1/accounts", `{"username":"ALICE.dev","email":"x@example.com"}`, nil)
	if code != 409 || out["error"] != "username_taken" || out["suggestions"] == nil {
		t.Fatalf("taken: %d %v", code, out)
	}
	code, out = do(t, "POST", ts.URL+"/v1/accounts", `{"username":"bob","email":"A.L.I.C.E+2@gmail.com"}`, nil)
	if code != 409 || out["error"] != "email_taken" {
		t.Fatalf("email taken: %d %v", code, out)
	}
	code, out = do(t, "GET", ts.URL+"/v1/usernames/ALICE.DEV/availability", "", nil)
	if code != 200 || out["status"] != "taken" {
		t.Fatalf("check after signup: %d %v", code, out)
	}
	code, out = do(t, "GET", ts.URL+"/v1/emails/availability?email=a.lice%2Bspam%40gmail.com", "", nil)
	if code != 200 || out["status"] != "taken" {
		t.Fatalf("email check: %d %v", code, out)
	}
	code, out = do(t, "POST", ts.URL+"/v1/accounts", `{"username":"x","email":"y"}`, nil)
	if code != 400 || out["error"] != "invalid_username" {
		t.Fatalf("invalid: %d %v", code, out)
	}
	code, out = do(t, "POST", ts.URL+"/v1/accounts", `{"username":"carol","email":"c@x.com"}`, map[string]string{"Idempotency-Key": "no spaces!"})
	if code != 400 {
		t.Fatalf("bad idempotency key: %d %v", code, out)
	}
	if code, _ = do(t, "GET", ts.URL+"/", "", nil); code != 200 {
		t.Fatalf("demo page: %d", code)
	}
}

func TestEmailCheckIsRateLimited(t *testing.T) {
	ts := newServer(t, true)
	limited := false
	for i := 0; i < 20; i++ {
		code, _ := do(t, "GET", ts.URL+"/v1/emails/availability?email=a%40b.com", "", nil)
		if code == http.StatusTooManyRequests {
			limited = true
			break
		}
	}
	if !limited {
		t.Fatal("email availability should be rate limited")
	}
}
