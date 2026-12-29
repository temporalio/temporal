package failpointgrpc

import "go.temporal.io/testx/failpoint"

func UnaryServerInterceptor(*failpoint.Registry, func(string, any) []failpoint.ScopeValue) {}

func StreamServerInterceptor(*failpoint.Registry, func(string, any) []failpoint.ScopeValue) {}

func AttachRegistryUnary(*failpoint.Registry) {}
