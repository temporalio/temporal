package proxy

import (
	"context"

	"google.golang.org/grpc/metadata"
)

// reqCtx copies the incoming headers of ctx to its outgoing headers, unless header forwarding is
// disabled or the outgoing context already has the header.
func (s *adminServiceProxyServer) reqCtx(ctx context.Context) context.Context {
	if s.disableHeaderForwarding {
		return ctx
	}

	// gRPC hands out a copy of the incoming metadata, so it can be mutated.
	incoming, _ := metadata.FromIncomingContext(ctx)

	// Drop transport headers that the outgoing connection sets itself.
	incoming.Delete("user-agent")
	incoming.Delete(":authority")
	incoming.Delete("content-type")
	if len(incoming) == 0 {
		return ctx
	}

	// The outgoing metadata is a copy as well.
	outgoing, _ := metadata.FromOutgoingContext(ctx)
	if outgoing == nil {
		outgoing = metadata.MD{}
	}
	for k, v := range incoming {
		if len(outgoing.Get(k)) == 0 {
			outgoing.Set(k, v...)
		}
	}
	return metadata.NewOutgoingContext(ctx, outgoing)
}
