package a

import (
	"unsafe"

	fp "go.temporal.io/testx/failpoint"
)

var packageSwitch = fp.NewSwitch("a.switch", "package-level switch")

var errPackage = fp.DeclareError("a.err", nil)

var packageWrapper = fp.NewWrapper("a.wrapper", "a call")

var packageWrapper2 = fp.NewWrapper2("a.wrapper2", "a call", func(int) []fp.ScopeValue { return nil }, func(string) []fp.ScopeValue { return nil })

var (
	packageFault = fp.NewFaultKey("a.fault", "package-level fault")
	packageKeys  = []fp.Switch{keepSwitch(fp.NewSwitch("a.nested", "nested initializer"))}
)

func keepSwitch(key fp.Switch) fp.Switch { return key }

var makeSwitch = func() fp.Switch {
	return fp.NewSwitch("a.closure", "package-level closure") // want `declare failpoint keys at package level`
}

var immediateSwitch = func() fp.Switch {
	return fp.NewSwitch("a.immediate", "immediately invoked closure") // want `declare failpoint keys at package level`
}()

var _ [unsafe.Sizeof(fp.NewSwitch("a.type", "type expression"))]byte // want `declare failpoint keys at package level`

func init() {
	fp.NewSwitch("a.init", "init function") // want `declare failpoint keys at package level`
}

func localWrappers() {
	_ = fp.NewWrapper("a.local_wrapper", "a call")                                                                                          // want `declare failpoint keys at package level`
	_ = fp.NewWrapper2("a.local_wrapper2", "a call", func(int) []fp.ScopeValue { return nil }, func(string) []fp.ScopeValue { return nil }) // want `declare failpoint keys at package level`
}

func localError() {
	_ = fp.DeclareError("a.local_err", nil) // want `declare failpoint keys at package level`
}

func localVar() {
	var key = fp.NewFaultKey("a.local", "local variable") // want `declare failpoint keys at package level`
	_ = key
}

func (s *server) declare() {
	(fp.NewFaultKey)("a.method", "method body") // want `declare failpoint keys at package level`
	s.NewSwitch("a.other", "unrelated method")
	NewSwitch("a.localFunc", "unrelated function")
}

func (*server) NewSwitch(string, string) {}

func NewSwitch(string, string) {}
