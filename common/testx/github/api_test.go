package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"golang.org/x/time/rate"
)

type apiSuite struct {
	parallelsuite.Suite[*apiSuite]
}

func TestAPI(t *testing.T) {
	parallelsuite.Run(t, &apiSuite{})
}

func (s *apiSuite) TestGetJSONRetriesAfterRateLimit() {
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		attempts++
		if attempts == 1 {
			writer.Header().Set("Retry-After", "0")
			writer.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = writer.Write([]byte(`{}`))
	}))
	defer server.Close()

	endpoint := testEndpoint(server.URL, server.Client())

	var response map[string]any
	s.NoError(endpoint.getJSON(context.Background(), "/test", &response))
	s.Equal(2, attempts)
}

func (s *apiSuite) TestGetJSONFailsAfterRateLimitRetry() {
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		attempts++
		writer.Header().Set("Retry-After", "0")
		writer.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	endpoint := testEndpoint(server.URL, server.Client())

	err := endpoint.getJSON(context.Background(), "/test", &map[string]any{})
	var rateLimitErr *RateLimitError
	s.ErrorAs(err, &rateLimitErr)
	s.Equal("429 Too Many Requests", rateLimitErr.Status)
	s.Equal(2, attempts)
}

func (s *apiSuite) TestGetJSONFailsWhenRateLimitRetryRequestFails() {
	attempts := 0
	client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Status:     "429 Too Many Requests",
				Header:     http.Header{"Retry-After": []string{"0"}},
				Body:       io.NopCloser(strings.NewReader("rate limited")),
			}, nil
		}
		return nil, errors.New("connection reset")
	})}

	endpoint := testEndpoint("https://api.example.test", client)

	err := endpoint.getJSON(context.Background(), "/test", &map[string]any{})
	var rateLimitErr *RateLimitError
	s.ErrorAs(err, &rateLimitErr)
	s.ErrorContains(rateLimitErr, "GitHub retry request failed")
	s.Equal(2, attempts)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func testEndpoint(url string, client *http.Client) *apiEndpoint {
	return &apiEndpoint{
		url:     url,
		client:  client,
		limiter: rate.NewLimiter(rate.Inf, 1),
		token:   func(context.Context) (string, error) { return "test-token", nil },
	}
}
