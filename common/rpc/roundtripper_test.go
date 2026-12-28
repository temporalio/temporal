package rpc

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/membership"
	"go.uber.org/mock/gomock"
)

type captureRoundTripper struct {
	lastURLHost string
	lastHost    string
}

func (c *captureRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	c.lastURLHost = req.URL.Host
	c.lastHost = req.Host
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       http.NoBody,
		Request:    req,
	}, nil
}

func TestRoundTripperFormatsHostPort(t *testing.T) {
	tests := []struct {
		name          string
		memberAddress string
		expectedHost  string
	}{
		{
			name:          "IPv6 member",
			memberAddress: "[fd00::1]:7233",
			expectedHost:  "[fd00::1]:8080",
		},
		{
			name:          "IPv4 member",
			memberAddress: "10.0.0.1:7233",
			expectedHost:  "10.0.0.1:8080",
		},
		{
			name:          "hostname member",
			memberAddress: "localhost:7233",
			expectedHost:  "localhost:8080",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			resolver := membership.NewMockServiceResolver(ctrl)
			resolver.EXPECT().
				AvailableMembers().
				Return([]membership.HostInfo{membership.NewHostInfoFromAddress(tt.memberAddress)}).
				Times(1)

			underlying := &captureRoundTripper{}
			rt := &roundTripper{
				resolver:   resolver,
				underlying: underlying,
				httpPort:   8080,
			}

			req := httptest.NewRequest(http.MethodGet, "http://frontend.invalid/namespace", nil)
			resp, err := rt.RoundTrip(req)
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, tt.expectedHost, underlying.lastURLHost)
			require.Equal(t, tt.expectedHost, underlying.lastHost)
			require.Equal(t, tt.expectedHost, req.URL.Host)
			require.Equal(t, tt.expectedHost, req.Host)
		})
	}
}
