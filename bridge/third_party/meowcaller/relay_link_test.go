package meowcaller

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeRelayChannel struct {
	mu     sync.Mutex
	sent   [][]byte
	recv   chan []byte
	closed chan struct{}
	once   sync.Once
}

func newFakeRelayChannel() *fakeRelayChannel {
	return &fakeRelayChannel{recv: make(chan []byte, 4), closed: make(chan struct{})}
}

func (c *fakeRelayChannel) Send(packet []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, errors.New("closed")
	default:
	}
	c.mu.Lock()
	c.sent = append(c.sent, bytes.Clone(packet))
	c.mu.Unlock()
	return len(packet), nil
}

func (c *fakeRelayChannel) Recv(buf []byte) (int, error) {
	select {
	case packet := <-c.recv:
		return copy(buf, packet), nil
	case <-c.closed:
		return 0, errors.New("closed")
	}
}

func (c *fakeRelayChannel) BufferedAmount() uint64 { return 0 }

func (c *fakeRelayChannel) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *fakeRelayChannel) sentCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.sent)
}

func TestRelayLinkCarriesTheLoopOverToAReplacementChannel(t *testing.T) {
	oldCh, newCh := newFakeRelayChannel(), newFakeRelayChannel()
	oldEndpoint := &relayEndpoint{relayName: "old"}
	newEndpoint := &relayEndpoint{relayName: "new"}
	link := newRelayLink(oldCh, oldEndpoint)

	received := make(chan string, 1)
	go func() {
		buf := make([]byte, 16)
		n, err := link.Recv(buf)
		if err != nil {
			received <- "error: " + err.Error()
			return
		}
		received <- string(buf[:n])
	}()
	if err := link.swap(newCh, newEndpoint); err != nil {
		t.Fatalf("swap: %v", err)
	}
	newCh.recv <- []byte("from-new")
	select {
	case got := <-received:
		if got != "from-new" {
			t.Fatalf("reader got %q across the swap, want the new channel's packet", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reader stalled on the retired channel")
	}
	if _, err := link.Send([]byte("x")); err != nil {
		t.Fatalf("send after swap: %v", err)
	}
	if oldCh.sentCount() != 0 || newCh.sentCount() != 1 {
		t.Fatalf("sent old=%d new=%d, want 0 and 1", oldCh.sentCount(), newCh.sentCount())
	}
	if link.Endpoint() != newEndpoint {
		t.Fatal("link still names the retired endpoint")
	}

	if err := link.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := link.Recv(make([]byte, 4)); err == nil {
		t.Fatal("a closed link kept reading")
	}
	if err := link.swap(newFakeRelayChannel(), oldEndpoint); err == nil {
		t.Fatal("a closed link accepted a replacement")
	}
}

// A write that has returned a partial result must not be replayed to a new relay.
type blockedPartialRelay struct {
	*fakeRelayChannel
	entered chan struct{}
}

func (c *blockedPartialRelay) Send(p []byte) (int, error) {
	close(c.entered)
	<-c.closed
	return 1, errors.New("partial write")
}
func TestRelayLinkDoesNotReplayPartialWrite(t *testing.T) {
	old := &blockedPartialRelay{fakeRelayChannel: newFakeRelayChannel(), entered: make(chan struct{})}
	next := newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{relayName: "old"})
	defer link.Close()
	result := make(chan error, 1)
	go func() { _, err := link.Send([]byte("packet")); result <- err }()
	select {
	case <-old.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("send not started")
	}
	if err := link.swap(next, &relayEndpoint{relayName: "next"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("partial write reported success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send blocked")
	}
	if next.sentCount() != 0 {
		t.Fatal("partial write replayed to replacement")
	}
}

type abortRecordingRelay struct {
	*fakeRelayChannel
	aborts int
	closes int
}

func (c *abortRecordingRelay) Abort() error { c.aborts++; return c.fakeRelayChannel.Close() }
func (c *abortRecordingRelay) Close() error { c.closes++; return c.fakeRelayChannel.Close() }
func TestRelayLinkAbortsExactlyOnce(t *testing.T) {
	old := &abortRecordingRelay{fakeRelayChannel: newFakeRelayChannel()}
	next := &abortRecordingRelay{fakeRelayChannel: newFakeRelayChannel()}
	link := newRelayLink(old, &relayEndpoint{})
	if err := link.swap(next, &relayEndpoint{}); err != nil {
		t.Fatal(err)
	}
	if err := link.Close(); err != nil {
		t.Fatal(err)
	}
	if err := link.Close(); err != nil {
		t.Fatal(err)
	}
	if old.aborts != 1 || next.aborts != 1 || old.closes != 0 || next.closes != 0 {
		t.Fatalf("old abort/close %d/%d new %d/%d", old.aborts, old.closes, next.aborts, next.closes)
	}
}

func TestRelayLinkInstallTransfersOwnershipBeforeRetirement(t *testing.T) {
	old, next := newFakeRelayChannel(), newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{relayName: "old"})
	defer link.Close()
	retired, err := link.install(next, &relayEndpoint{relayName: "new"})
	if err != nil || retired != old || link.generation() != 1 {
		t.Fatalf("transfer: %v %v", retired, err)
	}
	select {
	case <-old.closed:
		t.Fatal("install performed retirement I/O")
	default:
	}
	if err := abortRelayChannel(retired); err != nil {
		t.Fatal(err)
	}
	next.recv <- []byte("new")
	buf := make([]byte, 8)
	n, gen, err := link.recvGeneration(buf)
	if err != nil || gen != 1 || string(buf[:n]) != "new" {
		t.Fatalf("read: %d %d %v", n, gen, err)
	}
}

func TestRelayLinkRejectedInstallLeavesCandidateOwnedByCaller(t *testing.T) {
	old, next := newFakeRelayChannel(), newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{relayName: "old"})
	_ = link.Close()
	retired, err := link.install(next, &relayEndpoint{relayName: "new"})
	if err == nil || retired != nil || link.generation() != 0 {
		t.Fatal("closed link accepted replacement")
	}
	select {
	case <-next.closed:
		t.Fatal("rejected candidate was closed by link")
	default:
	}
	_ = next.Close()
}

// A selected channel may finish a read after Close has returned.
type completingRelayRead struct {
	*fakeRelayChannel
	entered chan struct{}
	release chan struct{}
}

func (c *completingRelayRead) Recv(buf []byte) (int, error) {
	close(c.entered)
	<-c.release
	return copy(buf, []byte("completed")), nil
}

func TestRelayLinkRejectsCompletedReadAfterClose(t *testing.T) {
	old := &completingRelayRead{newFakeRelayChannel(), make(chan struct{}), make(chan struct{})}
	link := newRelayLink(old, &relayEndpoint{})
	type result struct {
		n   int
		err error
	}
	finished := make(chan result, 1)
	go func() {
		n, _, err := link.recvGeneration(make([]byte, 16))
		finished <- result{n, err}
	}()
	select {
	case <-old.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("read did not start")
	}
	if err := link.Close(); err != nil {
		t.Fatal(err)
	}
	close(old.release)
	select {
	case got := <-finished:
		if got.n != 0 || got.err == nil {
			t.Fatalf("closed link returned data: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read did not complete")
	}
}

func TestRelayLinkGenerationBoundSend(t *testing.T) {
	old, next := newFakeRelayChannel(), newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{relayName: "old"})
	defer link.Close()
	generation := link.generation()
	if n, err := link.sendForGeneration([]byte("before"), generation); n != 6 || err != nil {
		t.Fatalf("current generation send: %d %v", n, err)
	}
	if err := link.swap(next, &relayEndpoint{relayName: "next"}); err != nil {
		t.Fatal(err)
	}
	if n, err := link.sendForGeneration([]byte("stale"), generation); n != 0 || !errors.Is(err, errRelayGenerationChanged) {
		t.Fatalf("stale generation send: %d %v", n, err)
	}
	if old.sentCount() != 1 || next.sentCount() != 0 {
		t.Fatal("stale response was submitted")
	}
	if n, err := link.sendForGeneration([]byte("current"), link.generation()); n != 7 || err != nil || next.sentCount() != 1 {
		t.Fatalf("replacement generation send: %d %v", n, err)
	}
}

func TestRelayLinkGenerationBoundSendDoesNotReplayAfterSelection(t *testing.T) {
	old := &blockedPartialRelay{fakeRelayChannel: newFakeRelayChannel(), entered: make(chan struct{})}
	next := newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{})
	defer link.Close()
	generation := link.generation()
	type result struct {
		n   int
		err error
	}
	finished := make(chan result, 1)
	go func() {
		n, err := link.sendForGeneration([]byte("packet"), generation)
		finished <- result{n, err}
	}()
	select {
	case <-old.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("send did not start")
	}
	if err := link.swap(next, &relayEndpoint{}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-finished:
		if got.n != 1 || got.err == nil || errors.Is(got.err, errRelayGenerationChanged) {
			t.Fatalf("partial write lost its result: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send blocked")
	}
	if next.sentCount() != 0 {
		t.Fatal("partial response replayed")
	}
}

func TestRelayLinkRegistersConsentBeforeReplacementRead(t *testing.T) {
	old, next := newFakeRelayChannel(), newFakeRelayChannel()
	link := newRelayLink(old, &relayEndpoint{relayName: "old"})
	defer link.Close()
	var consent relayConsentTransactions
	now := time.Unix(100, 0)
	id := [12]byte{9}
	next.recv <- []byte("reply")
	registered := 0
	retired, err := link.installWithRegistration(next, &relayEndpoint{relayName: "new"}, func(gen uint64) {
		registered++
		consent.remember(id, gen, now)
	})
	if err != nil || retired != old || registered != 1 {
		t.Fatal("replacement registration failed")
	}
	_ = abortRelayChannel(retired)
	buf := make([]byte, 8)
	_, gen, err := link.recvGeneration(buf)
	if err != nil || gen != 1 || consent.consume(id, 0, now) || !consent.consume(id, gen, now) {
		t.Fatal("replacement response was not registered for its generation")
	}
	_ = link.Close()
	_, err = link.installWithRegistration(old, nil, func(uint64) { registered++ })
	if err == nil || registered != 1 {
		t.Fatal("failed install registered consent")
	}
}

type queuedRelayChannel struct {
	*fakeRelayChannel
	queued atomic.Uint64
}

func (c *queuedRelayChannel) Send(packet []byte) (int, error) {
	n, err := c.fakeRelayChannel.Send(packet)
	c.queued.Add(uint64(n))
	return n, err
}

func (c *queuedRelayChannel) BufferedAmount() uint64 { return c.queued.Load() }

func TestRelayQueueReservesHeadroomAcrossConcurrentWriters(t *testing.T) {
	c := &queuedRelayChannel{fakeRelayChannel: newFakeRelayChannel()}
	link := newRelayLink(c, &relayEndpoint{})
	defer link.Close()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	generation := link.generation()
	video := make([]byte, 8192)
	var wg sync.WaitGroup
	for range 48 {
		wg.Go(func() {
			n, err := sendMediaTaskPacketForGeneration(ctx, cancel, "video", link, generation, video)
			if (err == nil && n != len(video)) || (err != nil && (err != errRelayMediaCongested || n != 0)) {
				t.Errorf("unexpected video queue result %d %v", n, err)
			}
		})
	}
	wg.Wait()
	if got := c.BufferedAmount(); got != relayVideoQueueLimit {
		t.Fatalf("video queue is %d bytes, want %d", got, relayVideoQueueLimit)
	}

	audio := make([]byte, relayAudioQueueLimit-relayVideoQueueLimit)
	if n, err := sendMediaTaskPacket(ctx, cancel, "audio", link.sendAudio, audio); err != nil || n != len(audio) {
		t.Fatalf("audio could not use reserved space: %d %v", n, err)
	}
	if n, err := sendMediaTaskPacket(ctx, cancel, "audio", link.sendAudio, []byte{1}); n != 0 || err != errRelayMediaCongested || ctx.Err() != nil {
		t.Fatalf("audio refusal should be local and nonterminal: %d %v %v", n, err, ctx.Err())
	}
	control := make([]byte, relayControlQueueLimit-relayAudioQueueLimit)
	if n, err := link.sendForGeneration(control, generation); err != nil || n != len(control) {
		t.Fatalf("control could not use reserved space: %d %v", n, err)
	}
	if n, err := link.Send([]byte{2}); n != 0 || err != errRelayControlCongested {
		t.Fatalf("control exceeded hard ceiling: %d %v", n, err)
	}
	c.queued.Store(0) // Simulate acknowledgement or expiry of queued data.
	if n, err := link.sendVideoForGeneration(video, generation); err != nil || n != len(video) {
		t.Fatalf("video did not recover on queue drain: %d %v", n, err)
	}
}
