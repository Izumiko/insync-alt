package rcloneadapter

import (
	"fmt"
	"sync"

	"github.com/rclone/rclone/fs/config/configmap"
)

// MemoryConfigMap implements configmap.Mapper in memory without ever touching rclone.conf.
// Token updates invoke onTokenUpdate synchronously while serialized by persistMu so concurrent
// refreshes cannot persist out-of-order tokens.
type MemoryConfigMap struct {
	mu             sync.RWMutex
	values         map[string]string
	persistMu      sync.Mutex
	onTokenUpdate  func(tokenJSON string) error
	lastPersistErr error
}

var _ configmap.Mapper = (*MemoryConfigMap)(nil)

// NewMemoryConfigMap copies initial into a new MemoryConfigMap and registers an optional
// callback invoked whenever the "token" key changes.
func NewMemoryConfigMap(initial map[string]string, onTokenUpdate func(tokenJSON string) error) *MemoryConfigMap {
	copied := make(map[string]string, len(initial))
	for k, v := range initial {
		copied[k] = v
	}
	return &MemoryConfigMap{
		values:        copied,
		onTokenUpdate: onTokenUpdate,
	}
}

// Get returns the value stored under key and whether it was present.
func (m *MemoryConfigMap) Get(key string) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.values[key]
	return v, ok
}

// Set stores value under key. When key is "token", value differs from the previous value, and
// onTokenUpdate is set, the callback runs outside mu while serialized by persistMu.
// Lock order is strictly persistMu -> mu.
func (m *MemoryConfigMap) Set(key, value string) {
	if key == "token" && m.onTokenUpdate != nil {
		m.persistMu.Lock()
		defer m.persistMu.Unlock()

		m.mu.Lock()
		prev := m.values[key]
		changed := value != prev
		m.values[key] = value
		m.mu.Unlock()

		if !changed {
			return
		}

		err := m.onTokenUpdate(value)

		m.mu.Lock()
		if err != nil {
			m.lastPersistErr = fmt.Errorf("persist refreshed token: %w", err)
		} else {
			m.lastPersistErr = nil
		}
		m.mu.Unlock()
		return
	}

	m.mu.Lock()
	m.values[key] = value
	m.mu.Unlock()
}

// Snapshot returns a detached copy of all key-value pairs currently in the map.
func (m *MemoryConfigMap) Snapshot() map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string, len(m.values))
	for k, v := range m.values {
		out[k] = v
	}
	return out
}

// LastPersistError returns the error from the most recent token persistence attempt, if any.
func (m *MemoryConfigMap) LastPersistError() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastPersistErr
}
