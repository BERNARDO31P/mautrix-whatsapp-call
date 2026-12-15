//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestCutoverRollbackPinsActualRunningImages(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	actual := map[string]string{}
	tagged := map[string]string{}
	ids := map[string]string{}
	for i, s := range legacyServices {
		ids[s] = strings.Repeat(string(rune('a'+i)), 12)
		id := "sha256:" + strings.Repeat(string(rune('1'+i)), 64)
		actual[ids[s]] = id
		tagged[id] = id
	}
	var changes []string
	var invocations [][]string
	run := func(_ context.Context, args []string) ([]byte, error) {
		invocations = append(invocations, slices.Clone(args))
		switch {
		case args[0] == "container" && args[1] == "inspect":
			if got := actual[args[4]]; got != "" {
				return []byte(got + "\n"), nil
			}
		case args[0] == "image" && args[1] == "inspect":
			if got := tagged[args[4]]; got != "" {
				return []byte(got + "\n"), nil
			}
		case args[0] == "image" && args[1] == "tag":
			tagged[args[3]] = args[2]
			changes = append(changes, args[3])
			return nil, nil
		case slices.Contains(args, "ps"):
			return []byte(ids[args[len(args)-1]] + "\n"), nil
		case slices.Contains(args, "up"):
			if !slices.Contains(args, "--pull") || !slices.Contains(args, "never") {
				t.Fatal("rollback could pull a moving image tag")
			}
			return nil, nil
		}
		return nil, errors.New("synthetic docker action unavailable")
	}
	d := dockerCutoverDriver{p: dockerCutoverPlan{Project: "matrix", ProjectDir: root, BaseFiles: []string{root + "/compose.yml"}},
		overlay: composeCutoverPlan{ConfigDir: root}, receipt: cutoverReceipt{Version: 2}, run: run}
	if err := d.pinLegacyImages(ctx); err != nil {
		t.Fatal(err)
	}
	if len(changes) != 3 || len(d.receipt.Images) != 3 {
		t.Fatal("not all old images were pinned")
	}
	for i, s := range legacyServices {
		if pin := d.receipt.Images[i]; pin.Service != s || pin.ImageID != actual[ids[s]] {
			t.Fatal("image didn't come from the actual prior container")
		}
	}
	if err := d.pinLegacyImages(ctx); err != nil || len(changes) != 3 {
		t.Fatal("idempotent preparation retagged a pinned image", err)
	}
	start, err := d.verifiedRollbackInvoker(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = start("up", "--pull", "never", connectorName); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(invocations[len(invocations)-1], d.rollbackImagePath()) {
		t.Fatal("rollback omitted its exact image override")
	}
	first := d.receipt.Images[0]
	otherID := actual[ids[legacyServices[1]]]
	tagged[first.Tag] = otherID
	if _, err = d.verifiedRollbackInvoker(ctx); err == nil {
		t.Fatal("rollback accepted a retagged image")
	}
	if err = d.pinLegacyImages(ctx); err == nil || len(changes) != 3 {
		t.Fatal("overwrote a changed rollback tag", err)
	}
	tagged[first.Tag] = first.ImageID
	actual[ids[first.Service]] = otherID
	if err = d.verifyLegacyImagesRunning(ctx); err == nil {
		t.Fatal("wrong running rollback image passed")
	}
	actual[ids[first.Service]] = first.ImageID
	if err = d.verifyLegacyImagesRunning(ctx); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(d.rollbackImagePath(), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = d.verifiedRollbackInvoker(ctx); err == nil {
		t.Fatal("modified or mismatched image overlay was accepted")
	}
}
