package versioninfo

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// defaultCallTimeout bounds a version check, so that a service or proxy that accepts the connection
// and never answers cannot stop all later checks.
const defaultCallTimeout = 30 * time.Second

// ErrVersionNotFound is returned when the version info service does not know the reported version.
var ErrVersionNotFound = errors.New("version not found")

type Caller struct {
	Scheme string
	Host   string
	// Timeout of the whole call. Zero means 30 seconds.
	Timeout time.Duration
}

func NewCaller() Caller {
	return Caller{Scheme: "https", Host: "version-info.temporal.io"}
}

func (c Caller) Call(r *VersionCheckRequest) (*VersionCheckResponse, error) {
	err := validateRequest(r)
	if err != nil {
		return nil, err
	}
	u := c.getUrl(r)
	tr := &http.Transport{
		DisableKeepAlives:   true,
		MaxIdleConnsPerHost: -1,
	}
	if c.Scheme == "https" {
		tr.TLSClientConfig = &tls.Config{}
	}
	timeout := c.Timeout
	if timeout == 0 {
		timeout = defaultCallTimeout
	}
	client := &http.Client{Transport: tr, Timeout: timeout}
	reqBody, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest("POST", u.String(), bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: bad response code %v", ErrVersionNotFound, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bad response code %v", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	versionCheckResponse := &VersionCheckResponse{}
	if err := json.Unmarshal(body, versionCheckResponse); err != nil {
		return nil, err
	}
	if err := validateResponse(versionCheckResponse); err != nil {
		return nil, err
	}
	return versionCheckResponse, nil
}

func validateResponse(r *VersionCheckResponse) error {
	if len(r.Products) == 0 {
		return errors.New("invalid response: missing product list")
	}
	firstProduct := r.Products[0]
	if firstProduct.Product == "" || firstProduct.Current.Version == "" || firstProduct.Recommended.Version == "" {
		return errors.New("invalid response: missing product name, current or recommended version")
	}
	return nil
}
func validateRequest(r *VersionCheckRequest) error {
	if r.Product == "" || r.Version == "" || r.ClusterID == "" || r.DB == "" || r.OS == "" || r.Arch == "" || r.Timestamp == 0 {
		return errors.New("invalid request: missing required fields")
	}
	for _, info := range r.SDKInfo {
		if info.Name == "" || info.Version == "" {
			return errors.New("invalid request: missing required fields")
		}
	}
	return nil
}

func (c Caller) getUrl(r *VersionCheckRequest) *url.URL {
	var u url.URL
	u.Scheme = c.Scheme
	u.Host = c.Host
	u.Path = "check"
	return &u
}
