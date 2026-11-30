package freeport

import (
	"net"
	"strconv"
	"testing"

	"go.temporal.io/testx/parallelsuite"
)

type freeportSuite struct {
	parallelsuite.Suite[*freeportSuite]
}

func TestFreeport(t *testing.T) {
	parallelsuite.Run(t, &freeportSuite{})
}

func (s *freeportSuite) TestMustGetFreePort() {
	port := MustGetFreePort()

	l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	s.NoError(err)
	s.NoError(l.Close())
}
