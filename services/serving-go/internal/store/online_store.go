package store

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var ErrStoreUnavailable = errors.New("online store unavailable")

type OnlineStore interface {
	Put(featureGroup, entityKey string, features map[string]any, ttl time.Duration)
	Get(featureGroup, entityKey string) (map[string]any, bool, error)
}

type entry struct {
	features  map[string]any
	expiresAt time.Time
}

// MemoryStore is a thread-safe TTL key-value store with chaos fault-injection hooks.
type MemoryStore struct {
	mu              sync.RWMutex
	data            map[string]entry
	InjectFailure   atomic.Bool
	InjectLatencyMs atomic.Int64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data: make(map[string]entry),
	}
}

func compositeKey(featureGroup, entityKey string) string {
	return featureGroup + "::" + entityKey
}

func (m *MemoryStore) Put(featureGroup, entityKey string, features map[string]any, ttl time.Duration) {
	cp := make(map[string]any, len(features))
	for k, v := range features {
		cp[k] = v
	}
	m.mu.Lock()
	m.data[compositeKey(featureGroup, entityKey)] = entry{
		features:  cp,
		expiresAt: time.Now().Add(ttl),
	}
	m.mu.Unlock()
}

func (m *MemoryStore) Get(featureGroup, entityKey string) (map[string]any, bool, error) {
	if lat := m.InjectLatencyMs.Load(); lat > 0 {
		time.Sleep(time.Duration(lat) * time.Millisecond)
	}
	if m.InjectFailure.Load() {
		return nil, false, ErrStoreUnavailable
	}

	k := compositeKey(featureGroup, entityKey)
	m.mu.RLock()
	e, ok := m.data[k]
	m.mu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	if time.Now().After(e.expiresAt) {
		m.mu.Lock()
		delete(m.data, k)
		m.mu.Unlock()
		return nil, false, nil
	}

	cp := make(map[string]any, len(e.features))
	for fk, fv := range e.features {
		cp[fk] = fv
	}
	return cp, true, nil
}
