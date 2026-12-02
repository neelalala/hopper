package ttl

import (
	"sync"
	"time"
)

type ttlEntry[V any] struct {
	value      V
	expiration time.Time
}

type ttlShard[K comparable, V any] struct {
	sync.Mutex
	data map[K]ttlEntry[V]

	defaultTTL time.Duration
	now        func() time.Time
}

func (s *ttlShard[K, V]) get(key K) (V, bool) {
	s.Lock()
	defer s.Unlock()

	return s.unsafeGet(key)
}

func (s *ttlShard[K, V]) unsafeGet(key K) (V, bool) {
	var zero V

	entry, ok := s.data[key]
	if !ok {
		return zero, false
	}

	if !entry.expiration.After(s.now()) {
		delete(s.data, key)
		return zero, false
	}
	return entry.value, true
}

func (s *ttlShard[K, V]) put(key K, val V) {
	s.Lock()
	defer s.Unlock()

	s.unsafePut(key, val)
}

func (s *ttlShard[K, V]) unsafePut(key K, val V) {
	s.data[key] = ttlEntry[V]{
		value:      val,
		expiration: s.now().Add(s.defaultTTL),
	}
}

func (s *ttlShard[K, V]) delete(key K) {
	s.Lock()
	defer s.Unlock()

	delete(s.data, key)
}

func (s *ttlShard[K, V]) deleteExpired() {
	now := s.now()
	s.Lock()
	defer s.Unlock()

	for key, val := range s.data {
		if !val.expiration.After(now) {
			delete(s.data, key)
		}
	}
}
