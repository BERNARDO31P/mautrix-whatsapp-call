package meowcaller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
)

func testVideoFeedbackScope(ssrc uint32) videoFeedbackScope {
	return videoFeedbackScope{ssrc: ssrc, receiver: &participantAudioReceiver{videoSSRC: ssrc}}
}

func TestVideoFeedbackWithoutMoreRTP(t *testing.T) {
	engine, call := testEngineWithOutgoingCall()
	owner := engine.lookup(call.ID())
	scope := testVideoFeedbackScope(911)
	channel := newFakeRelayChannel()
	defer channel.Close()
	link := newRelayLink(channel, nil)
	owner.groupReceivers = &participantReceiveRegistry{byVideoSSRC: map[uint32]*participantAudioReceiver{scope.ssrc: scope.receiver}}
	srtcpSender, err := newMediaSrtcpSender(iota32(), creatorJID().String(), 100, true)
	if err != nil {
		t.Fatal(err)
	}
	srtcpReceiver, err := newMediaSrtcpReceiver(iota32(), creatorJID().String())
	if err != nil {
		t.Fatal(err)
	}

	queue := newVideoFeedbackQueue()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	attempts := make(chan error, 4)
	go func() {
		defer close(done)
		var count int
		queue.run(ctx, func(target videoFeedbackScope) error {
			if count == 0 {
				// A busy local media writer must not block urgent call
				// updates while the feedback worker has owner locks.
				link.sendMu.Lock()
			}
			err := engine.sendVideoFeedback(ctx, call, owner, owner.groupReceivers, link, srtcpSender, target)
			if count == 0 {
				link.sendMu.Unlock()
			}
			count++
			attempts <- err
			return err
		})
	}()
	// Bind represents an authenticated packet observed earlier. The next
	// request comes from downstream while the RTP reader is silent.
	ticket := queue.bind(scope, time.Now())
	queue.request(ticket.handle, time.Now())
	select {
	case err := <-attempts:
		if !errors.Is(err, errRelayControlCongested) {
			t.Fatalf("busy local send: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("no feedback after a downstream request without another RTP packet")
	}
	select {
	case err := <-attempts:
		if err != nil {
			t.Fatalf("no-packet retry: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("throttled feedback did not retry while RTP was silent")
	}
	channel.mu.Lock()
	var packet []byte
	if len(channel.sent) == 1 {
		packet = channel.sent[0]
	}
	channel.mu.Unlock()
	plain, _, ok := srtcpReceiver.unprotect(100, packet)
	if !ok || !rtp.RtcpRequestsKeyframe(plain, scope.ssrc) || rtp.RtcpRequestsKeyframe(plain, scope.ssrc+1) {
		t.Fatal("retry did not write an authenticated PLI for the known remote SSRC")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("feedback worker did not exit with the call")
	}
}

func TestVideoFeedbackThrottleAndWakeAreParticipantScoped(t *testing.T) {
	queue := newVideoFeedbackQueue()
	now := time.Unix(100, 0)
	first := queue.bind(testVideoFeedbackScope(1), now)
	second := queue.bind(testVideoFeedbackScope(2), now)
	queue.observe(first, true, now)
	ticket, revision, _ := queue.claim(now)
	if ticket != first {
		t.Fatal("assembly loss did not request an initial keyframe")
	}
	queue.complete(ticket, revision, nil)
	next := now.Add(videoPLIInterval)
	if ticket, _, due := queue.claim(next.Add(-time.Nanosecond)); ticket != nil || !due.Equal(next) {
		t.Fatal("PLI retry ignored the throttle or lost its timer")
	}
	queue.request(second.handle, now.Add(time.Millisecond))
	if ticket, revision, _ := queue.claim(now.Add(time.Millisecond)); ticket != second {
		t.Fatal("one participant's retry throttled a different participant")
	} else {
		queue.complete(ticket, revision, nil)
	}
	for i := 1; i < 3; i++ {
		ticket, revision, _ := queue.claim(now.Add(time.Duration(i) * videoPLIInterval))
		if ticket != first {
			t.Fatal("loss recovery did not stay pending during silence")
		}
		queue.complete(ticket, revision, nil)
	}
	if ticket, _, due := queue.claim(now.Add(videoFeedbackWindow)); ticket != nil || !due.IsZero() {
		t.Fatal("a silent stream caused unbounded feedback attempts")
	}
}

func TestVideoFeedbackKeepsNewExplicitRequestButStopsOnRecoveredIDR(t *testing.T) {
	queue := newVideoFeedbackQueue()
	now := time.Unix(100, 0)
	target := queue.bind(testVideoFeedbackScope(1), now)
	queue.observe(target, true, now)
	queue.request(target.handle, now)
	ticket, revision, _ := queue.claim(now)
	if ticket != target {
		t.Fatal("missing initial recovery request")
	}
	queue.observe(target, false, now.Add(time.Millisecond))
	queue.request(target.handle, now.Add(2*time.Millisecond))
	queue.complete(ticket, revision, nil)
	ticket, revision, _ = queue.claim(now.Add(videoPLIInterval))
	if ticket != target {
		t.Fatal("completion consumed an explicit request raised during the previous send")
	}
	queue.complete(ticket, revision, nil)
	if ticket, _, due := queue.claim(now.Add(2 * videoPLIInterval)); ticket != nil || !due.IsZero() {
		t.Fatal("recovered IDR or successful explicit feedback did not stop retries")
	}
}

func TestVideoFeedbackRejectsRetiredOwnerAndScopes(t *testing.T) {
	for _, variant := range []string{"camera", "camera-stopped", "relay", "receiver", "same-roster-transaction", "replaced-owner", "ended", "canceled", "group-key", "group-role", "group-ended"} {
		t.Run(variant, func(t *testing.T) {
			engine, call := testEngineWithOutgoingCall()
			owner := engine.lookup(call.ID())
			scope := testVideoFeedbackScope(1)
			channel := newFakeRelayChannel()
			defer channel.Close()
			link := newRelayLink(channel, nil)
			registry := &participantReceiveRegistry{byVideoSSRC: map[uint32]*participantAudioReceiver{1: scope.receiver}}
			owner.groupReceivers = registry
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if variant == "group-key" || variant == "group-role" || variant == "group-ended" {
				owner.group, scope.group = true, true
				registry.hasGroupUpdate, registry.hasEpoch = true, true
				registry.transactionID = 4
				registry.installedEpoch.transactionID = 3
				call.groupState = &GroupCallState{TransactionID: 4}
				scope.epoch = registry.participantMediaEpochLocked()
				scope.sender, scope.device, scope.pid, scope.hasPID = peerJID(), peerJID(), 0, true
				scope.role = call.videoRole(scope.epoch, scope.sender, scope.device, scope.pid, scope.hasPID)
			}
			switch variant {
			case "camera":
				call.directCameraRevision++
			case "camera-stopped":
				call.lastVideoControl = &VideoState{Raw: 6}
			case "relay":
				if err := link.swap(newFakeRelayChannel(), nil); err != nil {
					t.Fatal(err)
				}
			case "receiver":
				registry.byVideoSSRC[1] = &participantAudioReceiver{}
			case "same-roster-transaction":
				registry.rosterGeneration++
			case "replaced-owner":
				engine.calls[call.ID()] = &engineCall{call: call, groupReceivers: registry}
			case "ended":
				call.phase = CallPhaseEnded
			case "canceled":
				cancel()
			case "group-key":
				registry.installedEpoch.transactionID = 4
			case "group-role":
				call.advanceScreenRoleLocked(scope.sender.ToNonAD())
			case "group-ended":
				// Provider group terminal ownership is separate from a
				// direct camera control. Ending it fences every target.
				call.phase = CallPhaseEnded
			}
			// nil sender panics if stale authorization reaches encryption.
			err := engine.sendVideoFeedback(ctx, call, owner, registry, link, nil, scope)
			if !errors.Is(err, errVideoFeedbackRetired) && !errors.Is(err, errRelayGenerationChanged) {
				t.Fatalf("stale scope not rejected: %v", err)
			}
			if channel.sentCount() != 0 {
				t.Fatal("old transport got feedback")
			}
		})
	}
}

func TestVideoFeedbackQueueBoundsAndRetiresOldClosures(t *testing.T) {
	queue := newVideoFeedbackQueue()
	now := time.Unix(100, 0)
	if queue.bind(videoFeedbackScope{ssrc: 100}, now) != nil ||
		queue.bind(videoFeedbackScope{ssrc: 1, receiver: &participantAudioReceiver{videoSSRC: 2}}, now) != nil {
		t.Fatal("unbound or mismatched authenticated SSRC was queued")
	}
	old := queue.bind(testVideoFeedbackScope(1), now)
	currentScope := old.scope
	currentScope.relayGeneration++
	current := queue.bind(currentScope, now)
	queue.request(old.handle, now)
	if ticket, _, due := queue.claim(now); ticket != nil || !due.IsZero() {
		t.Fatal("retired callback crossed into the replacement relay")
	}
	queue.request(current.handle, now)
	for i := uint32(2); i <= maxVideoFeedbackTargets; i++ {
		queue.request(queue.bind(testVideoFeedbackScope(i), now).handle, now)
	}
	if queue.bind(testVideoFeedbackScope(maxVideoFeedbackTargets+1), now) != nil ||
		len(queue.targets) != maxVideoFeedbackTargets {
		t.Fatal("too many active feedback sources")
	}
	if queue.bind(testVideoFeedbackScope(maxVideoFeedbackTargets+1), now.Add(videoFeedbackWindow)) == nil ||
		len(queue.targets) != maxVideoFeedbackTargets {
		t.Fatal("expired sources blocked new feedback")
	}
}
