// Package focus contains a candidate Go port of transport discovery, isolated
// from the shipped Rust worker and the WhatsApp connector.
package focus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

const maxResponse = 256 * 1024

type discoveryEndpoint struct {
	path  string
	field string
}

var endpoints = [...]discoveryEndpoint{
	{"_matrix/client/v1/rtc/transports", "transports"},
	{"_matrix/client/unstable/org.matrix.msc4143/rtc/transports", "rtc_transports"},
}

// Discovery uses the configured homeserver only. Transport URLs in responses
// are untrusted input to the separate SFU admission policy, never destinations
// for this Matrix bearer token.
type Discovery struct {
	base   *url.URL
	token  string
	client http.Client
}

const composeHomeserver = "http://synapse:8008"

func NewDiscovery(homeserver, token string, transport http.RoundTripper) (*Discovery, error) {
	return newDiscovery(homeserver, token, transport, false)
}

// NewComposeDiscovery is the one intentional plaintext client-server hop
// already used between the worker and Synapse on the deployment-private
// Compose network. It cannot be pointed at a different origin.
func NewComposeDiscovery(token string, transport http.RoundTripper) (*Discovery, error) {
	return newDiscovery(composeHomeserver, token, transport, true)
}

func newDiscovery(homeserver, token string, transport http.RoundTripper, compose bool) (*Discovery, error) {
	base, err := url.Parse(homeserver)
	if err != nil || (base.Scheme != "https" && !(compose && homeserver == composeHomeserver)) ||
		base.Hostname() == "" || base.User != nil || base.Fragment != "" || base.RawQuery != "" || base.ForceQuery || base.Opaque != "" {
		return nil, errors.New("invalid configured Matrix homeserver URL")
	}
	if compose && transport == nil {
		// Do not forward the private Compose hop through an environment proxy.
		standard, ok := http.DefaultTransport.(*http.Transport)
		if !ok {
			return nil, errors.New("private Compose transport is unavailable")
		}
		defaultTransport := standard.Clone()
		defaultTransport.Proxy = nil
		transport = defaultTransport
	}
	return &Discovery{
		base: base, token: token,
		client: http.Client{
			Timeout: 10 * time.Second, Transport: transport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// Transports keeps both generations of focus URL, and any extension fields,
// intact. served reports whether there was an answer, even for an empty list.
// Only an unavailable endpoint permits trying the earlier route.
func (d *Discovery) Transports(ctx context.Context) (entries []json.RawMessage, served bool, err error) {
	return d.transports(ctx, nil)
}

func (d *Discovery) transports(ctx context.Context, current func() bool) (entries []json.RawMessage, served bool, err error) {
	for _, endpoint := range endpoints {
		response, status, err := d.fetch(ctx, endpoint, current)
		if err != nil {
			return nil, false, err
		}
		entries, served, err = parse(endpoint, status, response)
		if served || err != nil {
			return entries, served, err
		}
	}
	return nil, false, nil
}

func (d *Discovery) fetch(ctx context.Context, endpoint discoveryEndpoint, current func() bool) ([]byte, int, error) {
	target := d.base.JoinPath(endpoint.path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, 0, errors.New("cannot construct MatrixRTC discovery request")
	}
	if d.token != "" {
		req.Header.Set("Authorization", "Bearer "+d.token)
	}
	if current != nil && !current() {
		return nil, 0, ErrStalePublication
	}
	response, err := d.client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("MatrixRTC discovery request: %w", err)
	}
	defer response.Body.Close()
	value, err := io.ReadAll(io.LimitReader(response.Body, maxResponse+1))
	if err != nil {
		return nil, 0, errors.New("could not read MatrixRTC discovery response")
	}
	if len(value) > maxResponse {
		return nil, 0, errors.New("MatrixRTC discovery response exceeds the local limit")
	}
	return value, response.StatusCode, nil
}

func parse(endpoint discoveryEndpoint, status int, response []byte) ([]json.RawMessage, bool, error) {
	var data map[string]json.RawMessage
	parseErr := json.Unmarshal(response, &data)
	var code *string
	if parseErr == nil {
		_ = json.Unmarshal(data["errcode"], &code)
	}
	if status < 200 || status >= 300 {
		if code != nil && *code == "M_UNRECOGNIZED" || code == nil && status == http.StatusNotFound {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("MatrixRTC transport discovery returned HTTP %d", status)
	}
	if parseErr != nil || data == nil || code != nil {
		return nil, false, errors.New("invalid MatrixRTC discovery response")
	}
	list, present := data[endpoint.field]
	if !present && endpoint.field == endpoints[1].field && len(data) == 0 {
		return []json.RawMessage{}, true, nil
	}
	list = bytes.TrimSpace(list)
	if !present || !bytes.HasPrefix(list, []byte("[")) {
		return nil, false, errors.New("missing MatrixRTC transport list")
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(list, &entries); err != nil {
		return nil, false, errors.New("invalid MatrixRTC transport list")
	}
	return entries, true, nil
}
