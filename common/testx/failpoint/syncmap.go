package failpoint

import "sync"

// syncMap is a typed sync.Map. A hit is lock-free, so executions of keys it already holds need no
// lock, unlike with a map guarded by a mutex.
type syncMap[K comparable, V any] struct {
	m sync.Map
}

func (s *syncMap[K, V]) load(key K) (V, bool) {
	v, ok := s.m.Load(key)
	typed, _ := v.(V) //nolint:revive // a stored nil of an interface type is a hit
	return typed, ok
}

func (s *syncMap[K, V]) store(key K, value V) {
	s.m.Store(key, value)
}

func (s *syncMap[K, V]) loadOrStore(key K, value V) (V, bool) {
	v, loaded := s.m.LoadOrStore(key, value)
	typed, _ := v.(V) //nolint:revive // a stored nil of an interface type is a hit
	return typed, loaded
}
