//go:build test_dep

package failpoint

type registryExt struct {
	ext syncMap[any, any]
}

// Ext returns the value stored under key, creating it with init on first use. It lets another
// package keep state per registry without the registry knowing about it. The key must be
// comparable; use an unexported type so that no other package can reach the value.
//
// Ext exists only under the test_dep build tag.
func (r *Registry) Ext(key any, init func() any) any {
	if v, ok := r.ext.load(key); ok {
		return v
	}
	v, _ := r.ext.loadOrStore(key, init())
	return v
}
