// Package api exposes the handle service over HTTP (design doc §10).
package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"handleuniq/internal/handles"
)

//go:embed demo.html
var demoPage []byte

type Server struct {
	svc *handles.Service
	log *slog.Logger

	rateLimit   bool
	checkLimit  *limiter
	emailLimit  *limiter
	signupLimit *limiter
}

// New builds the HTTP server. rateLimit should only be false for load tests
// and the race demo.
func New(svc *handles.Service, log *slog.Logger, rateLimit bool) *Server {
	return &Server{
		svc: svc, log: log, rateLimit: rateLimit,
		checkLimit:  newLimiter(20, 40), // username checks: 20/s per client, burst 40
		emailLimit:  newLimiter(1, 5),   // email checks are an enumeration risk (design §11)
		signupLimit: newLimiter(0.5, 5), // reservations + signups
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(demoPage)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /v1/usernames/{name}/availability", s.limit(s.checkLimit, s.checkUsername))
	mux.HandleFunc("GET /v1/emails/availability", s.limit(s.emailLimit, s.checkEmail))
	mux.HandleFunc("POST /v1/accounts", s.limit(s.signupLimit, s.signup))
	return withTimeout(mux, 5*time.Second)
}

func (s *Server) checkUsername(w http.ResponseWriter, r *http.Request) {
	res, err := s.svc.CheckUsername(r.Context(), r.PathValue("name"))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) checkEmail(w http.ResponseWriter, r *http.Request) {
	res, err := s.svc.CheckEmail(r.Context(), r.URL.Query().Get("email"))
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) signup(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Username string `json:"username"`
		Email    string `json:"email"`
	}
	if !readJSON(w, r, &body) {
		return
	}
	acct, err := s.svc.Signup(r.Context(), handles.SignupRequest{
		SignupID: r.Header.Get("Idempotency-Key"), Username: body.Username, Email: body.Email,
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"accountId": acct.ID, "username": acct.Username, "signupId": acct.SignupID,
	})
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	var inv *handles.InvalidError
	var taken *handles.TakenError
	switch {
	case errors.As(err, &inv):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_" + inv.Field, "message": inv.Err.Error()})
	case errors.Is(err, handles.ErrBadSignupID):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_idempotency_key", "message": err.Error()})
	case errors.As(err, &taken):
		body := map[string]any{"error": taken.Err.Error()}
		if len(taken.Suggestions) > 0 {
			body["suggestions"] = taken.Suggestions
		}
		writeJSON(w, http.StatusConflict, body)
	case errors.Is(err, handles.ErrIdempotencyMismatch):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	case errors.Is(err, handles.ErrTryAgain):
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	case errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusGatewayTimeout, map[string]string{"error": "timeout"})
	default:
		s.log.Error("request failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad_json", "message": err.Error()})
		return false
	}
	return true
}

func withTimeout(h http.Handler, d time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), d)
		defer cancel()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

// ---- per-client token bucket (production: at the edge / WAF, design §11) ----

type limiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]*bucket
	lastGC  time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newLimiter(rate, burst float64) *limiter {
	return &limiter{rate: rate, burst: burst, buckets: map[string]*bucket{}, lastGC: time.Now()}
}

func (l *limiter) allow(client string) bool {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.lastGC) > time.Minute {
		for k, b := range l.buckets {
			if now.Sub(b.last) > 5*time.Minute {
				delete(l.buckets, k)
			}
		}
		l.lastGC = now
	}
	b, ok := l.buckets[client]
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[client] = b
	}
	b.tokens = min(l.burst, b.tokens+now.Sub(b.last).Seconds()*l.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func (s *Server) limit(l *limiter, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.rateLimit && !l.allow(clientID(r)) {
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "rate_limited"})
			return
		}
		h(w, r)
	}
}

// clientID identifies the caller. Behind a trusted load balancer, use the
// left-most X-Forwarded-For entry it sets; here we use the socket address.
func clientID(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return strings.TrimSpace(host)
}
