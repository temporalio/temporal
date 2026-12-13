//go:build !test_dep

package failpoint

// registryExt is empty without the test_dep build tag: see Registry.Ext.
type registryExt struct{}
