package focus

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestDiscoveryPreservesTransitionalFieldsAfterConfirmedUnavailableRoute(t *testing.T) {
	const transitional = `{"type":"livekit","livekit_service_url":"https://matrix.example.invalid/livekit/jwt","url":"wss://matrix.example.invalid/livekit/sfu","extension":true}`
	for _, unavailable := range []struct {
		code int
		body string
	}{{404, "not found"}, {400, `{"errcode":"M_UNRECOGNIZED"}`}} {
		hits := 0
		d, err := NewDiscovery("https://matrix.example.invalid", "synthetic", transportFunc(func(req *http.Request) (*http.Response, error) {
			t.Helper()
			if req.Method != http.MethodGet || req.URL.Host != "matrix.example.invalid" || req.Header.Get("Authorization") != "Bearer synthetic" {
				t.Fatal("discovery escaped its authenticated endpoint")
			}
			route := endpoints[hits]
			if req.URL.Path != "/"+route.path {
				t.Fatalf("wrong route %q", req.URL.Path)
			}
			hits++
			if hits == 1 {
				return &http.Response{StatusCode: unavailable.code, Body: io.NopCloser(strings.NewReader(unavailable.body))}, nil
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"rtc_transports":[` + transitional + `]}`))}, nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		entries, served, err := d.Transports(context.Background())
		if err != nil || !served || len(entries) != 1 || string(entries[0]) != transitional || hits != 2 {
			t.Fatalf("transitional reply not preserved: served=%v count=%d hits=%d err=%v", served, len(entries), hits, err)
		}
	}
}

func TestDiscoverDoesNotTreatErrorsOrEmptyStableAnswersAsFallback(t *testing.T) {
	for _, tc := range []struct {
		code    int
		payload string
		failure bool
	}{
		{200, `{"transports":[]}`, false},
		{200, `{"transports":null}`, true},
		{200, `{"errcode":"M_UNRECOGNIZED"}`, true},
		{200, `{}`, true},
		{200, "broken", true},
		{403, `{"errcode":"M_FORBIDDEN"}`, true},
		{404, `{"errcode":"M_NOT_FOUND"}`, true},
		{307, "", true},
		{200, strings.Repeat(" ", maxResponse+1), true},
	} {
		hits := 0
		d, err := NewDiscovery("https://matrix.example.invalid", "synthetic", transportFunc(func(req *http.Request) (*http.Response, error) {
			t.Helper()
			hits++
			if req.URL.Host != "matrix.example.invalid" || hits != 1 {
				t.Fatal("unexpected discovery or redirect destination")
			}
			return &http.Response{
				StatusCode: tc.code,
				Header:     http.Header{"Location": {"https://other.example.invalid/hop"}},
				Body:       io.NopCloser(strings.NewReader(tc.payload)),
			}, nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		entries, served, err := d.Transports(context.Background())
		if (err != nil) != tc.failure || served == tc.failure || len(entries) != 0 || hits != 1 {
			t.Fatalf("HTTP %d: served=%v count=%d hits=%d err=%v", tc.code, served, len(entries), hits, err)
		}
	}
}

func TestUnstableEmptyObjectIsAValidServedEmptyList(t *testing.T) {
	entries, served, err := parse(endpoints[1], 200, []byte("{}"))
	if err != nil || !served || entries == nil || len(entries) != 0 {
		t.Fatalf("unexpected result %v, %v, %v", entries, served, err)
	}
}
