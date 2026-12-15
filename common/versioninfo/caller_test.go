package versioninfo_test

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/versioninfo"
)

func TestPostInfo(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			t.Errorf("Method != POST (%s)", r.Method)
		}
		if r.URL.Path != "/check" {
			t.Errorf("URL.Path != /check (%s)", r.URL.Path)
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("Content-Type != application/json (%s)", r.Header.Get("Content-Type"))
		}
		defer r.Body.Close()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("Failed to read request body %s", err)
		}
		versionCheckRequest := &versioninfo.VersionCheckRequest{}
		err = json.Unmarshal(body, versionCheckRequest)
		if err != nil {
			t.Fatalf("Failed to unmarshal request body %s", err)
		}
		// Unmarshalling works
		res, err := json.Marshal(versioninfo.VersionCheckResponse{
			Products: []versioninfo.ProductVersionReport{
				{
					Product: "server",
					Current: versioninfo.ReleaseInfo{
						Version:     "0.1",
						ReleaseTime: time.Now().UnixNano(),
						Notes:       "",
					},
					Recommended: versioninfo.ReleaseInfo{
						Version:     "0.1",
						ReleaseTime: time.Now().UnixNano(),
						Notes:       "",
					},
					Instructions: "instructions",
					Alerts:       []versioninfo.Alert{},
				},
			},
		})
		if err != nil {
			t.Fatalf("Failed to marshal response %s", err)
		}
		if _, err := w.Write(res); err != nil {
			t.Fatalf("Failed to write response %s", err)
		}
	}))
	u, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("Request failed: %s", err)
	}
	caller := &versioninfo.Caller{Scheme: u.Scheme, Host: u.Host}
	sdkInfo := []versioninfo.SDKInfo{{
		Name:    "sdk-java",
		Version: "3.11",
	}}
	_, err = caller.Call(&versioninfo.VersionCheckRequest{
		Product:   "server",
		Version:   "0.1",
		ClusterID: "foo",
		DB:        "cassandra",
		OS:        "linux",
		Arch:      "arm64",
		Timestamp: time.Now().UnixNano(),
		SDKInfo:   sdkInfo,
	})
	if err != nil {
		t.Fatalf("Request failed: %s", err)
	}
}

func TestCallStatusCodes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		isNotFound bool
	}{
		{name: "not found", status: http.StatusNotFound, isNotFound: true},
		{name: "unavailable", status: http.StatusServiceUnavailable, isNotFound: false},
		{name: "bad request", status: http.StatusBadRequest, isNotFound: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer ts.Close()
			u, err := url.Parse(ts.URL)
			require.NoError(t, err)
			caller := &versioninfo.Caller{Scheme: u.Scheme, Host: u.Host}

			_, err = caller.Call(&versioninfo.VersionCheckRequest{
				Product:   "temporal-server",
				Version:   "1.32.0-dev",
				ClusterID: "foo",
				DB:        "sqlite",
				OS:        "linux",
				Arch:      "arm64",
				Timestamp: time.Now().UnixNano(),
			})
			require.Error(t, err)
			require.Equal(t, tc.isNotFound, errors.Is(err, versioninfo.ErrVersionNotFound))
		})
	}
}

func TestCallTimesOut(t *testing.T) {
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	defer ts.Close()
	defer close(release)
	u, err := url.Parse(ts.URL)
	require.NoError(t, err)
	caller := &versioninfo.Caller{Scheme: u.Scheme, Host: u.Host, Timeout: 50 * time.Millisecond}

	_, err = caller.Call(&versioninfo.VersionCheckRequest{
		Product:   "temporal-server",
		Version:   "1.31.2",
		ClusterID: "foo",
		DB:        "sqlite",
		OS:        "linux",
		Arch:      "arm64",
		Timestamp: time.Now().UnixNano(),
	})
	require.Error(t, err)
	require.NotErrorIs(t, err, versioninfo.ErrVersionNotFound)
}
