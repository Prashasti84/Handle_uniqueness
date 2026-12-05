// Package store is the source of truth (design doc §5 and §7).
//
// The uniqueness guarantee comes from one place: CreateAccount writes the
// username item, the email item and the account item in ONE atomic
// transaction, each conditioned on the key not existing. The database decides;
// exactly one concurrent signup can win a name. Implementations must keep the
// semantics documented here.
package store

import (
	"context"
	"errors"
)

type Status string

const (
	Active      Status = "ACTIVE"
	Quarantined Status = "QUARANTINED"
)

var (
	ErrUsernameTaken = errors.New("username_taken")
	ErrEmailTaken    = errors.New("email_taken")
	// ErrAccountExists: the account id (derived from the signup id) already
	// exists, i.e. this signup already happened. The caller decides whether it
	// is a harmless retry or a reused idempotency key.
	ErrAccountExists = errors.New("account_exists")
	// ErrConflict: another transaction touched the same item at the same
	// instant (DynamoDB TransactionConflict). Safe to retry.
	ErrConflict = errors.New("transaction_conflict")
	// ErrIdempotencyMismatch: same signup id, different request.
	ErrIdempotencyMismatch = errors.New("idempotency_key_reused")
	ErrNotFound            = errors.New("not_found")
)

// Handle is one item in the "handles" table. Key ("U#alice", "E#alice@gmail.com")
// is the partition key and the uniqueness constraint.
type Handle struct {
	Key       string
	AccountID string
	Status    Status
	ReleaseAt int64 // epoch seconds, set when QUARANTINED; also the DynamoDB TTL attribute
	NormV     int
}

// TakenAt reports whether the handle blocks a new signup at time now (epoch seconds).
func (h *Handle) TakenAt(now int64) bool {
	if h == nil {
		return false
	}
	if h.Status == Quarantined {
		return h.ReleaseAt > now
	}
	return true
}

type Account struct {
	ID          string `json:"accountId"`
	SignupID    string `json:"signupId"`
	Username    string `json:"username"` // display form as typed
	UsernameKey string `json:"usernameKey"`
	Email       string `json:"email"`
	EmailKey    string `json:"emailKey"`
	CreatedAt   int64  `json:"createdAt"` // epoch seconds
}

type Store interface {
	// CreateAccount atomically writes, as one transaction:
	//
	//	Put handles  {pk: UsernameKey, accountId, ACTIVE}  IF attribute_not_exists(pk) OR (st = QUARANTINED AND releaseAt < now)
	//	Put handles  {pk: EmailKey,    accountId, ACTIVE}  IF (same)
	//	Put accounts {accountId, ...}                      IF attribute_not_exists(accountId)
	//
	// All three are written or none are. signupID is the idempotency token.
	// Errors: ErrUsernameTaken (checked first), ErrEmailTaken, ErrAccountExists,
	// ErrConflict (retry), ErrIdempotencyMismatch.
	CreateAccount(ctx context.Context, signupID string, a Account, now int64) error

	// DeleteAccount atomically deletes the account and marks both handles
	// QUARANTINED until releaseAt (design §7.3).
	DeleteAccount(ctx context.Context, a Account, releaseAt int64) error

	// GetHandle returns nil, nil when the key does not exist. consistent=false
	// may read a stale replica (fine for advisory availability checks).
	GetHandle(ctx context.Context, key string, consistent bool) (*Handle, error)
	GetAccount(ctx context.Context, id string) (*Account, error)

	// ScanHandleKeys visits every handle key (used to warm Bloom filters).
	ScanHandleKeys(ctx context.Context, fn func(key string) error) error
}
