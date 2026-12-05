// Package handles implements availability checks and race-free signup.
//
// The whole design rests on one rule: the fast path only predicts, the
// database decides (design doc §0).
//   - Check (~98% of traffic) is FAST and almost always right. It may be stale
//     for a moment, so it is advisory.
//   - Signup (~2%) is ALWAYS right: one atomic DynamoDB transaction.
//
// A stale cache or Bloom filter can never create a duplicate. At worst the
// user sees a friendly 409 when they press "Sign up".
package handles

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	mrand "math/rand"

	"handleuniq/internal/bloom"
	"handleuniq/internal/cache"
	"handleuniq/internal/normalize"
	"handleuniq/internal/store"
)

var (
	ErrUsernameTaken       = store.ErrUsernameTaken
	ErrEmailTaken          = store.ErrEmailTaken
	ErrIdempotencyMismatch = store.ErrIdempotencyMismatch
	ErrTryAgain            = errors.New("try_again") // persistent transaction conflict
	ErrBadSignupID         = errors.New("idempotency key must be 8 to 36 characters [A-Za-z0-9_-]")
)

// InvalidError reports a field that failed validation.
type InvalidError struct {
	Field string
	Err   error
}

func (e *InvalidError) Error() string { return e.Field + ": " + e.Err.Error() }
func (e *InvalidError) Unwrap() error { return e.Err }

// TakenError is a 409 with alternative usernames.
type TakenError struct {
	Err         error // ErrUsernameTaken or ErrEmailTaken
	Suggestions []string
}

func (e *TakenError) Error() string { return e.Err.Error() }
func (e *TakenError) Unwrap() error { return e.Err }

type Config struct {
	TakenCacheTTL time.Duration // shared Redis taken-cache (design: 1 h)
	LocalCacheTTL time.Duration // per-pod hot-name cache (design: 5 min)
	Quarantine    time.Duration // how long a deleted account's names stay blocked (design: 30 days)
}

func DefaultConfig() Config {
	return Config{TakenCacheTTL: time.Hour, LocalCacheTTL: 5 * time.Minute, Quarantine: 30 * 24 * time.Hour}
}

type Service struct {
	cfg        Config
	store      store.Store
	usernames  bloom.Filter
	emails     bloom.Filter
	shared     cache.Taken  // regional taken-cache (Redis, or in-process)
	local      *cache.Local // per-pod cache for hot names like "john"
	clock      func() time.Time
	bloomReady atomic.Bool
	log        *slog.Logger
}

type Deps struct {
	Store     store.Store
	Usernames bloom.Filter
	Emails    bloom.Filter
	Shared    cache.Taken // optional; defaults to in-process
	Clock     func() time.Time
	Logger    *slog.Logger
}

func New(cfg Config, d Deps) *Service {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	s := &Service{
		cfg: cfg, store: d.Store, usernames: d.Usernames, emails: d.Emails,
		shared: d.Shared, local: cache.NewLocal(100_000, d.Clock), clock: d.Clock, log: d.Logger,
	}
	if s.shared == nil {
		s.shared = cache.NewLocal(1_000_000, d.Clock)
	}
	return s
}

func (s *Service) now() int64 { return s.clock().Unix() }

// WarmBloom loads every existing key into the Bloom filters. Until it
// finishes, checks skip the Bloom filter, because an empty filter would wrongly
// say "free". Production builds filters offline from the S3 export (design §8).
func (s *Service) WarmBloom(ctx context.Context) error {
	start := time.Now()
	count := 0
	err := s.store.ScanHandleKeys(ctx, func(key string) error {
		count++
		return s.filterFor(key).Add(ctx, key)
	})
	if err != nil {
		return err
	}
	s.bloomReady.Store(true)
	s.log.Info("bloom filters warm", "keys", count, "took", time.Since(start).Round(time.Millisecond))
	return nil
}

func (s *Service) filterFor(key string) bloom.Filter {
	if strings.HasPrefix(key, "E#") {
		return s.emails
	}
	return s.usernames
}

// ===================== Check path (fast, advisory) =====================

type Availability string

const (
	Available Availability = "available"
	Taken     Availability = "taken"
	Invalid   Availability = "invalid"
)

type CheckResult struct {
	Status      Availability `json:"status"`
	Reason      string       `json:"reason,omitempty"`
	Source      string       `json:"source,omitempty"` // layer that answered: local-cache, bloom, cache, db
	Suggestions []string     `json:"suggestions,omitempty"`
}

func (s *Service) CheckUsername(ctx context.Context, raw string) (CheckResult, error) {
	display, key, err := normalize.Username(raw)
	if err != nil {
		return CheckResult{Status: Invalid, Reason: err.Error()}, nil
	}
	res, err := s.checkKey(ctx, key)
	if err == nil && res.Status == Taken {
		res.Suggestions = s.Suggest(ctx, display, 3)
	}
	return res, err
}

func (s *Service) CheckEmail(ctx context.Context, raw string) (CheckResult, error) {
	key, err := normalize.Email(raw)
	if err != nil {
		return CheckResult{Status: Invalid, Reason: err.Error()}, nil
	}
	return s.checkKey(ctx, key)
}

func (s *Service) checkKey(ctx context.Context, key string) (CheckResult, error) {
	// 1. Per-pod cache of hot taken names.
	if t, _ := s.local.IsTaken(ctx, key); t {
		return CheckResult{Status: Taken, Source: "local-cache"}, nil
	}
	// 2. Bloom filter: "definitely not present" means free, with no DB call.
	if s.bloomReady.Load() {
		may, err := s.filterFor(key).MayContain(ctx, key)
		if err != nil {
			s.log.Warn("bloom unavailable, reading the database", "err", err)
		} else if !may {
			return CheckResult{Status: Available, Source: "bloom"}, nil
		}
	}
	// 3. Shared taken-cache. If Redis is down we simply fall through.
	if t, err := s.shared.IsTaken(ctx, key); err == nil && t {
		s.local.MarkTaken(ctx, key, s.cfg.LocalCacheTTL)
		return CheckResult{Status: Taken, Source: "cache"}, nil
	}
	// 4. Database, eventually consistent read from the local replica.
	h, err := s.store.GetHandle(ctx, key, false)
	if err != nil {
		return CheckResult{}, err
	}
	if h.TakenAt(s.now()) {
		s.markTaken(ctx, key) // taken stays taken for >= 30 days: safe to cache
		return CheckResult{Status: Taken, Source: "db"}, nil
	}
	return CheckResult{Status: Available, Source: "db"}, nil // "available" is NEVER cached
}

func (s *Service) markTaken(ctx context.Context, key string) {
	s.shared.MarkTaken(ctx, key, s.cfg.TakenCacheTTL)
	s.local.MarkTaken(ctx, key, s.cfg.LocalCacheTTL)
}

// Suggest returns up to n free variations of a username (advisory).
func (s *Service) Suggest(ctx context.Context, display string, n int) []string {
	base := strings.ToLower(display)
	r := mrand.New(mrand.NewSource(s.clock().UnixNano()))
	cands := []string{
		base + "_dev", "the" + base, base + "_", "real" + base, base + ".hq",
		fmt.Sprintf("%s%d", base, 10+r.Intn(90)),
		fmt.Sprintf("%s_%d", base, 100+r.Intn(900)),
		fmt.Sprintf("%s%d", base, 1000+r.Intn(9000)),
	}
	var out []string
	for _, c := range cands {
		if len(out) == n {
			break
		}
		disp, key, err := normalize.Username(c)
		if err != nil {
			continue
		}
		if res, err := s.checkKey(ctx, key); err == nil && res.Status == Available {
			out = append(out, disp)
		}
	}
	return out
}

// ===================== Signup path (authoritative) =====================

var signupIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{8,36}$`)

// NewSignupID returns a random idempotency token (DynamoDB allows up to 36 chars).
func NewSignupID() string {
	var b [12]byte
	rand.Read(b[:])
	return "sg_" + hex.EncodeToString(b[:])
}

// AccountIDFor derives the account id from the signup id, so a retried signup
// always targets the same account.
func AccountIDFor(signupID string) string {
	return "acc_" + strings.TrimPrefix(signupID, "sg_")
}

type SignupRequest struct {
	SignupID string // idempotency key (client generated, reused on retries)
	Username string
	Email    string
}

// Signup claims the username AND the email in one atomic transaction (§7.1).
func (s *Service) Signup(ctx context.Context, req SignupRequest) (*store.Account, error) {
	display, uKey, err := normalize.Username(req.Username)
	if err != nil {
		return nil, &InvalidError{"username", err}
	}
	eKey, err := normalize.Email(req.Email)
	if err != nil {
		return nil, &InvalidError{"email", err}
	}
	sid := req.SignupID
	if sid == "" {
		sid = NewSignupID()
	} else if !signupIDRe.MatchString(sid) {
		return nil, ErrBadSignupID
	}
	a := store.Account{
		ID: AccountIDFor(sid), SignupID: sid, Username: display, UsernameKey: uKey,
		Email: strings.TrimSpace(req.Email), EmailKey: eKey, CreatedAt: s.now(),
	}

	// TransactionConflict means two transactions hit the same item at the same
	// instant. Retry once with jitter; the retry then sees the winner (§7.1).
	for attempt := 0; ; attempt++ {
		err = s.store.CreateAccount(ctx, sid, a, s.now())
		if !errors.Is(err, store.ErrConflict) || attempt == 1 {
			break
		}
		time.Sleep(time.Duration(10+mrand.Intn(40)) * time.Millisecond)
	}

	if errors.Is(err, store.ErrUsernameTaken) || errors.Is(err, store.ErrEmailTaken) ||
		errors.Is(err, store.ErrAccountExists) {
		// Maybe the names are taken by US: this signup id already succeeded
		// (double click after the token window, or a lost response).
		prev, gerr := s.store.GetAccount(ctx, a.ID)
		if gerr != nil {
			return nil, gerr
		}
		if prev != nil {
			if prev.UsernameKey == uKey && prev.EmailKey == eKey {
				return prev, nil
			}
			return nil, ErrIdempotencyMismatch
		}
	}

	switch {
	case err == nil:
		// Make the new names visible to checks in this region right away
		// (best effort; production also does this from DynamoDB Streams).
		for _, k := range []string{uKey, eKey} {
			if err := s.filterFor(k).Add(ctx, k); err != nil {
				s.log.Warn("bloom add failed", "err", err)
			}
			s.markTaken(ctx, k)
		}
		return &a, nil
	case errors.Is(err, store.ErrAccountExists):
		return nil, ErrIdempotencyMismatch // account vanished between the two reads (deleted)
	case errors.Is(err, store.ErrUsernameTaken):
		s.markTaken(ctx, uKey)
		return nil, &TakenError{Err: ErrUsernameTaken, Suggestions: s.Suggest(ctx, display, 3)}
	case errors.Is(err, store.ErrEmailTaken):
		return nil, &TakenError{Err: ErrEmailTaken}
	case errors.Is(err, store.ErrConflict):
		return nil, ErrTryAgain
	}
	return nil, err
}

// DeleteAccount removes the account and quarantines its names (design §7.3).
func (s *Service) DeleteAccount(ctx context.Context, accountID string) error {
	a, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return err
	}
	if a == nil {
		return store.ErrNotFound
	}
	return s.store.DeleteAccount(ctx, *a, s.now()+int64(s.cfg.Quarantine.Seconds()))
}
