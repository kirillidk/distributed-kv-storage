package kvengine

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
)

var (
	ErrEmptyKey    = errors.New("Key can't be empty")
	ErrKeyNotFound = errors.New("Key not found")
	ErrNotANumber  = errors.New("Value is not a number")
	ErrOverflow    = errors.New("Value overflow")
)

const (
	SECONDS_IN_MONTH = uint64(30 * 24 * 60 * 60)
)

type Storage interface {
	Set(key string, value string, expiresAt uint64) error
	Get(key string) (string, uint64, error)
	EntryCount() uint64
	// Conditional mutations use the time recorded in the command, so replay
	// does not change its outcome when a key has since expired.
	Add(key string, value string, expiresAt, now uint64) (bool, error)
	Replace(key string, value string, expiresAt, now uint64) (bool, error)
	Delete(key string, now uint64) (bool, error)
	Incr(key string, delta int64, now uint64) (int64, error)
	Decr(key string, delta int64, now uint64) (int64, error)
}

type StorageEntry struct {
	value     storedValue
	expiresAt uint64
}

type MemoryStorage struct {
	values                    map[string]StorageEntry
	lock                      sync.RWMutex
	timeSource                TimeSource
	compression               ValueCompression
	logicalBytes, storedBytes uint64
}

// getAt uses the caller's lock and timestamp. Expired values still occupy storage.
func (m *MemoryStorage) getAt(key string, now uint64) (StorageEntry, bool) {
	v, ok := m.values[key]
	return v, ok && (v.expiresAt == 0 || now < v.expiresAt)
}

func (m *MemoryStorage) put(key string, value storedValue, expiresAt uint64) {
	old := m.values[key]
	m.logicalBytes = m.logicalBytes - uint64(old.value.logicalSize) + uint64(value.logicalSize)
	m.storedBytes = m.storedBytes - uint64(len(old.value.data)) + uint64(len(value.data))
	m.values[key] = StorageEntry{value: value, expiresAt: expiresAt}
}

func (m *MemoryStorage) valueBytes() (logical, stored uint64) {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return m.logicalBytes, m.storedBytes
}

func (m *MemoryStorage) Set(key string, value string, expiresAt uint64) error {
	if key == "" {
		return ErrEmptyKey
	}
	encoded := encodeValue(value, m.compression)
	m.lock.Lock()
	defer m.lock.Unlock()
	m.put(key, encoded, expiresAt)
	return nil
}

func (m *MemoryStorage) Get(key string) (string, uint64, error) {
	if key == "" {
		return "", 0, ErrEmptyKey
	}

	m.lock.RLock()
	entry, found := m.getAt(key, m.timeSource.Now())
	m.lock.RUnlock()
	if !found {
		return "", 0, ErrKeyNotFound
	}
	// The copied entry's string storage remains immutable after replacement.
	value, err := entry.value.decode()
	return value, entry.expiresAt, err
}

func (m *MemoryStorage) EntryCount() uint64 {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return uint64(len(m.values))
}

func (m *MemoryStorage) Add(key string, value string, expiresAt, now uint64) (bool, error) {
	if key == "" {
		return false, ErrEmptyKey
	}

	m.lock.Lock()
	defer m.lock.Unlock()
	if _, found := m.getAt(key, now); found {
		return false, nil
	}
	m.put(key, encodeValue(value, m.compression), expiresAt)
	return true, nil
}

func (m *MemoryStorage) Replace(key string, value string, expiresAt, now uint64) (bool, error) {
	if key == "" {
		return false, ErrEmptyKey
	}

	m.lock.Lock()
	defer m.lock.Unlock()
	if _, found := m.getAt(key, now); !found {
		return false, nil
	}
	m.put(key, encodeValue(value, m.compression), expiresAt)
	return true, nil
}

func (m *MemoryStorage) Delete(key string, now uint64) (bool, error) {
	if key == "" {
		return false, ErrEmptyKey
	}

	m.lock.Lock()
	defer m.lock.Unlock()
	v, found := m.getAt(key, now)
	if !found {
		return false, nil
	}
	m.logicalBytes -= uint64(v.value.logicalSize)
	m.storedBytes -= uint64(len(v.value.data))
	delete(m.values, key)
	return true, nil
}

func (m *MemoryStorage) Incr(key string, delta int64, now uint64) (int64, error) {
	if key == "" {
		return 0, ErrEmptyKey
	}

	m.lock.Lock()
	defer m.lock.Unlock()
	v, found := m.getAt(key, now)
	if !found {
		return 0, ErrKeyNotFound
	}
	value, err := v.value.decode()
	if err != nil {
		return 0, err
	}
	intValue, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, ErrNotANumber
	}
	if (delta > 0 && intValue > math.MaxInt64-delta) || (delta < 0 && intValue < math.MinInt64-delta) {
		return 0, ErrOverflow
	}
	newValue := intValue + delta
	m.put(key, encodeValue(strconv.FormatInt(newValue, 10), m.compression), v.expiresAt)
	return newValue, nil
}

func (m *MemoryStorage) Decr(key string, delta int64, now uint64) (int64, error) {
	if key == "" {
		return 0, ErrEmptyKey
	}

	m.lock.Lock()
	defer m.lock.Unlock()
	v, found := m.getAt(key, now)
	if !found {
		return 0, ErrKeyNotFound
	}
	value, err := v.value.decode()
	if err != nil {
		return 0, err
	}
	intValue, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, ErrNotANumber
	}
	if (delta > 0 && intValue < math.MinInt64+delta) || (delta < 0 && intValue > math.MaxInt64+delta) {
		return 0, ErrOverflow
	}
	newValue := intValue - delta
	m.put(key, encodeValue(strconv.FormatInt(newValue, 10), m.compression), v.expiresAt)
	return newValue, nil
}

func CreateMemoryStorage() Storage {
	return newMemoryStorage(CompressionNone)
}

func CreateMemoryStorageWithCompression(mode ValueCompression) (*MemoryStorage, error) {
	switch mode {
	case CompressionNone, CompressionFlate:
		return newMemoryStorage(mode), nil
	default:
		return nil, fmt.Errorf("unknown --value-compression %q: expected none or flate", mode)
	}
}

func newMemoryStorage(mode ValueCompression) *MemoryStorage {
	return &MemoryStorage{values: make(map[string]StorageEntry), timeSource: SystemTimeSource{}, compression: mode}
}
