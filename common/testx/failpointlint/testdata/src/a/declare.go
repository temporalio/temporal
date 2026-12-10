package a

import (
	"unsafe"

	fp "go.temporal.io/testx/failpoint"
)

var packageSwitch = fp.NewSwitch("a.switch", "package-level switch")

var errPackage = fp.DeclareError("a.Err", nil)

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

func localError() {
	_ = fp.DeclareError("a.LocalErr", nil) // want `declare failpoint keys at package level`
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
