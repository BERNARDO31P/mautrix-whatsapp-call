package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
)

const (
	directProviderPickup = 155 * time.Second
	groupProviderPickup  = 125 * time.Second
	matrixAnswerBudget   = 50 * time.Second
)

var ErrProviderPickup = errors.New("WhatsApp participant did not pick up")

type EarlyMediaState struct {
	AudioMuteKnown, AudioMuted bool
	VideoStateKnown            bool
	VideoState                 int
}

func (s *EarlyMediaState) observe(m rtcwire.Message, group bool) {
	switch m.Type {
	case "whatsapp_audio_mute", "whatsapp_audio_unmute":
		s.AudioMuteKnown = true
		s.AudioMuted = m.Type == "whatsapp_audio_mute"
	case "whatsapp_video_state":
		if m.State == 0 || m.State == 1 || m.State == 6 {
			if group || m.State != 0 || !s.VideoStateKnown || s.VideoState != 6 {
				s.VideoStateKnown, s.VideoState = true, m.State
			}
		}
	}
}

type ConnectedCall interface {
	// Run sends an answer only if the real Matrix join, explicit consent,
	// verified peer and media keys satisfy the deployment's call policy.
	Run(context.Context, *GatewayIngress, *rtcwire.Peer) error
	// Close must settle any local publication/slot ownership even after the
	// gateway canceled the call. It receives the session owner, not a dropped
	// join future, and must apply bounded owner-specific rollback.
	Close() error
}

type OutgoingJoin func(task, lifetime context.Context, req rtcwire.Message, remote admission.Peer, device trust.Result, initial EarlyMediaState) (ConnectedCall, error)

type OutgoingHooks struct {
	Setup func(context.Context, rtcwire.Message) (OutgoingSetup, error)
	// SetupScoped may retain authoritative local feed observers for the exact
	// gateway lifetime, not the short admission task context.
	SetupScoped func(task, lifetime context.Context, req rtcwire.Message) (OutgoingSetup, error)
	// Join obtains the connected session from the current Matrix room and local
	// device. Task context limits setup; lifetime owns the completed session.
	Join OutgoingJoin
}

// CallLoop supplies outgoing orchestration only. A complete incoming path and
// actual authenticated runtime remain explicit opt-ins.
type CallLoop struct {
	Outgoing OutgoingHooks
	Incoming IncomingHooks
}

func (CallLoop) Handle(context.Context, rtcwire.Message, *rtcwire.Peer) error {
	return ErrOutgoingUnavailable
}

func (c CallLoop) HandleStream(ctx context.Context, req rtcwire.Message, peer *rtcwire.Peer, interrupt func()) (err error) {
	if req.Type == "incoming" {
		return c.incoming(ctx, req, peer, interrupt)
	}
	if req.Type != "outgoing" || !validCall(req) || peer == nil || interrupt == nil || (c.Outgoing.Setup == nil) == (c.Outgoing.SetupScoped == nil) {
		return ErrOutgoingUnavailable
	}
	g := startGateway(ctx, req.CallID, peer.Read, interrupt)
	defer g.Close()
	var cleanupErr error
	defer func() {
		if !g.Live() && errors.Is(g.failure(), ErrGatewayEnded) {
			err = nil
		}
		err = errors.Join(err, cleanupErr)
	}()
	admit, cancelAdmission := context.WithTimeout(g.Context(), admissionBudget)
	var setup OutgoingSetup
	if c.Outgoing.SetupScoped != nil {
		setup, err = c.Outgoing.SetupScoped(admit, g.Context(), req)
	} else {
		setup, err = c.Outgoing.Setup(admit, req)
	}
	if err != nil {
		cancelAdmission()
		return err
	}
	joinCall := setup.Join
	if joinCall == nil {
		joinCall = c.Outgoing.Join
	}
	if setup.Current == nil || joinCall == nil {
		cancelAdmission()
		return ErrOutgoingUnavailable
	}
	originalCurrent := setup.Current
	setup.Current = func() bool { return g.Live() && originalCurrent() }
	dial, err := setup.Prepare(admit, req)
	if err != nil {
		cancelAdmission()
		return err
	}
	if !g.advance(ingressBeforeDial, ingressRinging) {
		cancelAdmission()
		return g.failure()
	}
	// dial inherits the phase's context. Cancel the admission timer only after
	// the one frame has either committed to the wire or failed.
	err = dial.WriteDial(admit, peer)
	cancelAdmission()
	if err != nil {
		return err
	}

	budget := directProviderPickup
	if req.Group {
		budget = groupProviderPickup
	}
	pickup, cancelPickup := context.WithTimeout(g.Context(), budget)
	var initial EarlyMediaState
	err = awaitProviderAnswer(pickup, g, dial, &initial, req.Group)
	cancelPickup()
	if err != nil {
		return err
	}

	join, cancelJoin := context.WithTimeout(g.Context(), matrixAnswerBudget)
	defer cancelJoin()
	if !dial.recheckForJoin() {
		return ErrDialFence
	}
	device, err := trust.Refresh(join, setup.DeviceQuery, setup.ValidatedDevices, req.ExpectedUserMXID, req.ExpectedDevice)
	if err != nil {
		return err
	}
	if !dial.trustEvidence.Same(device) || !dial.recheckForJoin() || join.Err() != nil {
		return ErrDialFence
	}
	effective := req
	effective.Video = dial.dial.Video
	session, err := joinCall(join, g.Context(), effective, dial.Peer(), device, initial)
	if session != nil {
		defer func() { cleanupErr = session.Close() }()
	}
	if err != nil {
		return err
	}
	if session == nil || join.Err() != nil || !setup.Current() || !g.advance(ingressJoining, ingressConnected) {
		return ErrDialFence
	}
	cancelJoin()
	return session.Run(g.Context(), g, peer)
}

func (o Outgoing) recheckForJoin() bool {
	if o.gate == nil || o.current == nil || !o.current() {
		return false
	}
	latest, err := o.gate.RecheckDial(o.check, o.proof)
	return err == nil && latest == o.remote
}

func providerPickupWindow(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return ErrProviderPickup
		}
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return ErrProviderPickup
	}
	return nil
}

func awaitProviderAnswer(ctx context.Context, g *GatewayIngress, dial Outgoing, state *EarlyMediaState, group bool) error {
	// Match the legacy worker's single absolute timer plus a separate
	// periodic admission review. Do not cancel a read just for a review:
	// a frame dequeued at that instant cannot be put back in order.
	review := time.NewTicker(time.Second)
	defer review.Stop()
	for {
		if !g.Live() {
			return g.failure()
		}
		if err := providerPickupWindow(ctx); err != nil {
			return err
		}
		if !dial.recheckForJoin() {
			return ErrDialFence
		}
		m, err := g.readWhile(ctx, review.C)
		if errors.Is(err, errGatewayReview) {
			continue
		}
		if err != nil {
			if g.Live() && errors.Is(err, context.DeadlineExceeded) {
				return ErrProviderPickup
			}
			return err
		}
		if !g.Live() {
			return g.failure()
		}
		if err := providerPickupWindow(ctx); err != nil {
			return err
		}
		if m.Type == "whatsapp_answered" {
			if !dial.recheckForJoin() {
				return ErrDialFence
			}
			if !g.Live() {
				return g.failure()
			}
			// The Matrix fence may finish after the provider deadline.
			// Never hand off a late answer to a new join budget.
			return providerPickupWindow(ctx)
		}
		state.observe(m, group)
	}
}
