package store

import (
	"context"
	"sync"
)

// Memory is an in-process Store with the same transaction semantics as the
// DynamoDB store: one mutex makes each CreateAccount / DeleteAccount atomic,
// which is the guarantee TransactWriteItems gives.
type Memory struct {
	mu       sync.Mutex
	handles  map[string]Handle
	accounts map[string]Account
}

func NewMemory() *Memory {
	return &Memory{handles: map[string]Handle{}, accounts: map[string]Account{}}
}

func (m *Memory) free(key string, now int64) bool {
	h, ok := m.handles[key]
	return !ok || (h.Status == Quarantined && h.ReleaseAt < now)
}

func (m *Memory) CreateAccount(_ context.Context, signupID string, a Account, now int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Conditions are evaluated in item order, like a cancelled DynamoDB
	// transaction reports them. There is deliberately no ClientRequestToken
	// emulation: this behaves like DynamoDB after the 10-minute token window,
	// so the service's own retry handling is what gets tested.
	switch {
	case !m.free(a.UsernameKey, now):
		return ErrUsernameTaken
	case !m.free(a.EmailKey, now):
		return ErrEmailTaken
	}
	if _, ok := m.accounts[a.ID]; ok {
		return ErrAccountExists
	}
	for _, k := range []string{a.UsernameKey, a.EmailKey} {
		m.handles[k] = Handle{Key: k, AccountID: a.ID, Status: Active, NormV: 1}
	}
	m.accounts[a.ID] = a
	return nil
}

func (m *Memory) DeleteAccount(_ context.Context, a Account, releaseAt int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.accounts[a.ID]; !ok {
		return ErrNotFound
	}
	for _, k := range []string{a.UsernameKey, a.EmailKey} {
		if h, ok := m.handles[k]; !ok || h.AccountID != a.ID || h.Status != Active {
			return ErrNotFound
		}
	}
	for _, k := range []string{a.UsernameKey, a.EmailKey} {
		h := m.handles[k]
		h.Status, h.ReleaseAt = Quarantined, releaseAt
		m.handles[k] = h
	}
	delete(m.accounts, a.ID)
	return nil
}

func (m *Memory) GetHandle(_ context.Context, key string, _ bool) (*Handle, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.handles[key]
	if !ok {
		return nil, nil
	}
	return &h, nil
}

func (m *Memory) GetAccount(_ context.Context, id string) (*Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.accounts[id]
	if !ok {
		return nil, nil
	}
	return &a, nil
}

func (m *Memory) ScanHandleKeys(_ context.Context, fn func(string) error) error {
	m.mu.Lock()
	keys := make([]string, 0, len(m.handles))
	for k := range m.handles {
		keys = append(keys, k)
	}
	m.mu.Unlock()
	for _, k := range keys {
		if err := fn(k); err != nil {
			return err
		}
	}
	return nil
}

// Snapshot returns copies of all handles and accounts (for invariant checks).
func (m *Memory) Snapshot() (map[string]Handle, map[string]Account) {
	m.mu.Lock()
	defer m.mu.Unlock()
	hs := make(map[string]Handle, len(m.handles))
	for k, v := range m.handles {
		hs[k] = v
	}
	as := make(map[string]Account, len(m.accounts))
	for k, v := range m.accounts {
		as[k] = v
	}
	return hs, as
}
