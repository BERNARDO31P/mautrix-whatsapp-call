//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeCoveragePinsEveryReadyIdentityAndTheReviewedPlans(t *testing.T) {
	base := t.TempDir()
	config, native := filepath.Join(base, "config"), filepath.Join(base, "native")
	if err := os.MkdirAll(config, 0700); err != nil {
		t.Fatal(err)
	}
	writeMarker := func(directory, user, device string) string {
		t.Helper()
		path := filepath.Join(native, "identities", directory, "matrixrtc-ready-v1")
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		v := nativeReadyIdentity{User: user, Device: device}
		body, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	write := func(name string, body []byte) string {
		t.Helper()
		path := filepath.Join(config, name)
		if err := os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	profiles := []byte(`{"profiles":[]}`)
	approvals := []byte(`{"routes":[]}`)
	installed := []byte(`{"revision":1}`)
	write("approvals.json", installed)
	write("profiles.json", profiles)
	write("approval-plan.json", approvals)
	first := writeMarker("first", "@first:example.invalid", "D1")
	writeMarker("second", "@second:example.invalid", "D2")
	proof, err := json.Marshal(nativeCoverageEvidence{
		Ready:     []legacyReadyPair{{"@first:example.invalid", "D1"}, {"@second:example.invalid", "D2"}},
		Profiles:  fullDigest(profiles),
		Approvals: fullDigest(approvals),
		Installed: fullDigest(installed),
	})
	if err != nil {
		t.Fatal(err)
	}
	d := dockerCutoverDriver{
		p:       dockerCutoverPlan{NativeCoverage: write("native-migration-coverage.json", proof)},
		overlay: composeCutoverPlan{ConfigDir: config, NativeState: native},
	}
	if err := d.checkNativeCoverage(context.Background()); err != nil {
		t.Fatalf("unchanged ready set and plans rejected: %v", err)
	}

	if err := os.Remove(first); err != nil {
		t.Fatal(err)
	}
	if err := d.checkNativeCoverage(context.Background()); err == nil {
		t.Fatal("accepted removal of a ready identity")
	}
	writeMarker("first", "@first:example.invalid", "D1")
	extra := writeMarker("third", "@third:example.invalid", "D3")
	if err := d.checkNativeCoverage(context.Background()); err == nil {
		t.Fatal("accepted a new ready identity after preparation")
	}
	if err := os.Remove(extra); err != nil {
		t.Fatal(err)
	}
	writeMarker("second", "@second:example.invalid", "REPLACEMENT")
	if err := d.checkNativeCoverage(context.Background()); err == nil {
		t.Fatal("accepted a changed fallback device")
	}

	writeMarker("second", "@second:example.invalid", "D2")
	write("approval-plan.json", []byte(`{"routes":[{}]}`))
	if err := d.checkNativeCoverage(context.Background()); err == nil {
		t.Fatal("accepted a changed approval plan")
	}
	write("approval-plan.json", approvals)
	write("approvals.json", []byte(`{"revision":2}`))
	if err := d.checkNativeCoverage(context.Background()); err == nil {
		t.Fatal("accepted an installed policy different from the prepared policy")
	}
	write("approvals.json", installed)
	if err := d.checkNativeCoverage(context.Background()); err != nil {
		t.Fatalf("original coverage did not become valid again: %v", err)
	}
}
