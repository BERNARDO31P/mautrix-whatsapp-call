package lksdk

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/server-sdk-go/v2/signalling"
)

func TestPinnedSignallingIgnoresAlternateRegionsInEveryPhase(t *testing.T) {
	const original = "wss://focus.example.invalid/livekit/sfu"
	alternate := &livekit.RegionInfo{Region: "alternate", Url: "wss://alternate.example.invalid/elsewhere"}
	params := connectionPlanParams{
		incomingRequestParams: connectionRequestParams{
			url: original, ctx: context.Background(), preferredRegion: alternate,
			connectParams: signalling.ConnectParams{PinSignallingURL: true},
		},
		connectedRegion: alternate,
		regionSettings:  &livekit.RegionSettings{Regions: []*livekit.RegionInfo{alternate}},
		token:           "synthetic-fixture",
	}
	for name, plan := range map[string]func(connectionPlanParams) ([]connectionAttemptParams, error){
		"initial": getConnectionPlanInitial, "resume": getConnectionPlanResuming, "reconnect": getConnectionPlanReconnecting,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := plan(params)
			if err != nil || len(got) != 1 || got[0].region.Url != original || got[0].token != params.token {
				t.Fatalf("incorrect pinned candidate: %v", err)
			}
		})
	}
}
func TestPinnedSignallingURLAndValidationClientRejectUnscopedUse(t *testing.T) {
	for _, bad := range []string{"https://example.invalid", "ws://example.invalid", "wss://user@example.invalid", "wss://example.invalid/path?room=other", "wss:///path", "wss://example.invalid/#x"} {
		if validatePinnedSignallingURL(bad) == nil {
			t.Fatalf("accepted unscoped join URL %q", bad)
		}
	}
	safe := signalValidationClient(true)
	if safe == http.DefaultClient || safe.CheckRedirect == nil || safe.CheckRedirect(&http.Request{URL: &url.URL{Scheme: "https", Host: "alternate.example.invalid"}}, nil) != http.ErrUseLastResponse {
		t.Fatal("pinned validation client can follow redirects")
	}
	if signalValidationClient(false) != http.DefaultClient {
		t.Fatal("normal SDK validation behavior changed")
	}
}

type pinnedValidationFixture func(*http.Request) (*http.Response, error)

func (f pinnedValidationFixture) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestPinnedSignallingValidationStopsBeforeRedirectedRequest(t *testing.T) {
	client := signalValidationClient(true)
	const path = "https://focus.example.invalid/livekit/sfu/rtc/validate"
	calls := 0
	client.Transport = pinnedValidationFixture(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.URL.String() != path || req.Header.Get("Authorization") != "Bearer fixture" {
			t.Fatal("validation went to a different URL or lost the scoped synthetic token")
		}
		return &http.Response{StatusCode: http.StatusFound, Request: req,
			Header: http.Header{"Location": {"https://focus.example.invalid/elsewhere"}},
			Body:   io.NopCloser(strings.NewReader(""))}, nil
	})
	req, err := http.NewRequest("GET", path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer fixture")
	reply, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer reply.Body.Close()
	if calls != 1 || reply.StatusCode != http.StatusFound {
		t.Fatal("validation followed an unscoped redirect")
	}
}
