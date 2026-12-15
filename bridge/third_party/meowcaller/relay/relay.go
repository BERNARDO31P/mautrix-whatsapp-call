package relay

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/logging"
	"github.com/pion/sctp"
	"github.com/rs/zerolog"
)

// Relay media transport: a pre-negotiated WebRTC DataChannel over
// SCTP-over-DTLS-over-UDP to a single WhatsApp relay endpoint. Only
// ClassifyRelayPacket is unit-testable; the connection path talks to a live relay.

// RelayPacketKind classifies a packet seen on the relay channel by its first byte.
type RelayPacketKind int

const (
	RelayPacketStun RelayPacketKind = iota
	RelayPacketRtcp
	RelayPacketRtp
	RelayPacketOther
)

const (
	// DataChannelLabel is the pre-negotiated (id=0) DataChannel label WA Web uses.
	DataChannelLabel = "pre-negotiated"
	// SctpPort is the SCTP-over-DTLS WebRTC port (a WebRTC convention; pion's
	// sctp.Client negotiates over the DTLS conn and does not take it as config).
	SctpPort = 5000
)

// ClassifyRelayPacket demuxes STUN from RTP/RTCP using the RTP version and payload
// type ranges. WhatsApp video RTCP sets a profile bit, so its first byte can be 0x91.
func ClassifyRelayPacket(data []byte, log ...zerolog.Logger) RelayPacketKind {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L57-L70
	lg := pickLog(log)
	if len(data) < 2 {
		lg.Trace().Int("packet_bytes", len(data)).Msg("relay packet too short to classify")
		return RelayPacketOther
	}
	first := data[0]
	if first&0xc0 != 0 {
		if data[1] >= 192 && data[1] <= 223 {
			lg.Trace().Int("packet_bytes", len(data)).Str("kind", "rtcp").Msg("classified relay packet")
			return RelayPacketRtcp
		}
		if first>>6 == 2 {
			lg.Trace().Int("packet_bytes", len(data)).Str("kind", "rtp").Msg("classified relay packet")
			return RelayPacketRtp
		}
		lg.Trace().Int("packet_bytes", len(data)).Str("kind", "other").Msg("classified relay packet")
		return RelayPacketOther
	}
	lg.Trace().Int("packet_bytes", len(data)).Str("kind", "stun").Msg("classified relay packet")
	return RelayPacketStun
}

// CallTransportError categorizes a relay-transport failure so a consumer can branch:
// Connect is fatal (the call can't reach the relay); Send/Recv are recoverable on an
// established channel.
type CallTransportError struct {
	Op  string // "connect", "send", or "recv"
	Err error
}

func (e *CallTransportError) Error() string { return "relay " + e.Op + ": " + e.Err.Error() }
func (e *CallTransportError) Unwrap() error { return e.Err }

// RelayMediaChannel is an open relay media channel; STUN/RTP/RTCP travel as binary
// DataChannel messages. It owns the whole stack so Close tears it down cleanly
// (the reference relies on Rust Drop; Go needs explicit cleanup).
type RelayMediaChannel struct {
	udp          net.PacketConn
	dtlsConn     net.Conn
	assoc        *sctp.Association
	dc           *datachannel.DataChannel
	log          zerolog.Logger
	stopLifetime func() bool
}

// WatchCancellation interrupts blocked media I/O when ctx is cancelled.
// Stop the returned watcher before releasing a temporary setup context.
func (c *RelayMediaChannel) WatchCancellation(ctx context.Context) func() bool {
	return watchSetupCancellation(ctx, c.udp)
}

// BindLifetime attaches the call context to the channel before it is shared.
// The channel owns this watcher until Close; bind exactly once.
func (c *RelayMediaChannel) BindLifetime(ctx context.Context) {
	c.stopLifetime = c.WatchCancellation(ctx)
}

// Abort interrupts the underlying transport before closing a failed setup.
func (c *RelayMediaChannel) Abort() error {
	_ = c.udp.Close()
	return c.Close()
}

// Close tears down the media stack in reverse order of construction.
func (c *RelayMediaChannel) Close() error {
	if c.stopLifetime != nil {
		defer c.stopLifetime()
	}
	c.log.Debug().Msg("tearing down relay media channel")
	var firstErr error
	for _, closer := range []func() error{c.dc.Close, c.assoc.Close, c.dtlsConn.Close, c.udp.Close} {
		if err := closer(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		c.log.Debug().Err(firstErr).Msg("relay media channel teardown error")
	}
	return firstErr
}

// Send writes one media/STUN packet as a binary DataChannel message.
func (c *RelayMediaChannel) Send(data []byte) (int, error) {
	// Live transport validation requires a real relay; no test vector is available.
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L118-L124
	n, err := c.dc.Write(data)
	err = relayWriteResult(n, len(data), err)
	if err != nil {
		c.log.Debug().Err(err).Int("packet_bytes", len(data)).Msg("relay send failed")
		return n, &CallTransportError{Op: "send", Err: err}
	}
	c.log.Trace().Int("packet_bytes", n).Msg("sent relay packet")
	return n, nil
}

// BufferedAmount reports the bytes the channel has accepted but not yet put on
// the wire. The media channel neither retransmits nor pushes back, so a send
// rate above the link's shows up here first.
func (c *RelayMediaChannel) BufferedAmount() uint64 {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/d3437534914af0dd56cfbb3148e2671389cdaaac/wacore/src/voip_control/transport.rs#L131-L133
	return c.dc.BufferedAmount()
}

// Recv reads one DataChannel message into buf, returning its length.
func (c *RelayMediaChannel) Recv(buf []byte) (int, error) {
	// Live transport validation requires a real relay; no test vector is available.
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L126-L132
	n, err := c.dc.Read(buf)
	if err != nil {
		c.log.Debug().Err(err).Msg("relay recv failed")
		return n, &CallTransportError{Op: "recv", Err: err}
	}
	c.log.Trace().Int("packet_bytes", n).Msg("received relay packet")
	return n, nil
}

// Count socket activity during setup without logging packet contents.
// This distinguishes a silent relay from a received but rejected handshake.
type countedPacketConn struct {
	net.PacketConn
	peer                                *net.UDPAddr
	sent, received                      atomic.Uint64
	peerReceived, foreignReceived       atomic.Uint64
	peerHandshake, peerAlert, peerOther atomic.Uint64
	firstOutboundRecord                 atomic.Uint32
}

func (c *countedPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	n, err := c.PacketConn.WriteTo(p, addr)
	if err == nil {
		c.sent.Add(1)
		if n == len(p) {
			c.firstOutboundRecord.CompareAndSwap(0, dtlsRecordMetadata(p))
		}
	}
	return n, err
}

func (c *countedPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(p)
	if err == nil {
		c.received.Add(1)
		if c.peer != nil {
			if source, ok := addr.(*net.UDPAddr); ok && source.Port == c.peer.Port && source.IP.Equal(c.peer.IP) && source.Zone == c.peer.Zone {
				c.peerReceived.Add(1)
				switch classifyHandshakeDatagram(p[:n]) {
				case 22:
					c.peerHandshake.Add(1)
				case 21:
					c.peerAlert.Add(1)
				default:
					c.peerOther.Add(1)
				}
			} else {
				c.foreignReceived.Add(1)
			}
		}
	}
	return n, addr, err
}

// Classify the first DTLS 1.0/1.2 record header, not its payload. This is
// diagnostic only; Pion remains responsible for protocol validation.
// Other formats (including encrypted records) are not evidence of a rejection.
func classifyHandshakeDatagram(p []byte) byte {
	if len(p) < 13 || p[1] != 0xfe || (p[2] != 0xff && p[2] != 0xfd) {
		return 0
	}
	if int(p[11])<<8|int(p[12]) > len(p)-13 {
		return 0
	}
	return p[0]
}

// dtlsRecordMetadata records only public record-header metadata. It deliberately
// excludes handshake bodies, random values, cookies and all key material.
// A zero value means the datagram did not contain a complete recognised record.
func dtlsRecordMetadata(p []byte) uint32 {
	kind := classifyHandshakeDatagram(p)
	if kind == 0 {
		return 0
	}
	return uint32(kind)<<16 | uint32(p[1])<<8 | uint32(p[2])
}

// ConnectRelayMedia connects the full media stack (UDP→DTLS→SCTP→DataChannel) to one
// relay endpoint. Self-signed cert; server-cert verification skipped (media auth is
// HBH SRTP, not DTLS). No vector — validated only against a live relay.
func ConnectRelayMedia(relayAddr *net.UDPAddr, opts ...Option) (*RelayMediaChannel, error) {
	// Live transport validation requires a real relay; no test vector is available.
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/41095d4e6ba4610e054e9ede3af1d5e88a83faee/src/voip/transport.rs#L136-L195
	return ConnectRelayMediaContext(context.Background(), relayAddr, opts...)
}

// ConnectRelayMediaContext binds setup I/O to ctx until ownership is transferred.
func ConnectRelayMediaContext(ctx context.Context, relayAddr *net.UDPAddr, opts ...Option) (*RelayMediaChannel, error) {
	if err := ctx.Err(); err != nil {
		return nil, &CallTransportError{Op: "connect", Err: err}
	}
	if relayAddr == nil {
		return nil, &CallTransportError{Op: "connect", Err: fmt.Errorf("missing relay address")}
	}
	cfg := resolveConfig(opts)
	if cfg.publicIPv4 && !isPublicRelayIPv4(relayAddr) {
		return nil, &CallTransportError{Op: "connect", Err: fmt.Errorf("relay destination is not external IPv4")}
	}
	lg := cfg.log
	lg.Debug().Str("relay_addr", relayAddr.String()).Msg("connecting relay media stack")
	// Roll back already-allocated resources if a later step fails.
	var cleanup []func() error
	var abortSocket func() error
	fail := func(err error) (*RelayMediaChannel, error) {
		abortFailedSetup(abortSocket, cleanup)
		lg.Debug().Err(err).Msg("relay media connect failed")
		return nil, &CallTransportError{Op: "connect", Err: err}
	}

	// 1. UDP socket.
	udp, err := openMediaSocket(cfg.packetConn, relayAddr)
	if err != nil {
		lg.Debug().Err(err).Msg("relay media connect failed")
		return nil, &CallTransportError{Op: "connect", Err: fmt.Errorf("bind udp: %w", err)}
	}
	abortSocket = udp.Close
	stopSetup := watchSetupCancellation(ctx, udp)
	defer stopSetup()
	lg.Debug().Str("local_addr", udp.LocalAddr().String()).Msg("relay udp socket bound")

	// 2. DTLS client (self-signed cert; skip server-cert verification).
	cert, err := selfsign.GenerateSelfSignedWithDNS("wa-voip")
	if err != nil {
		return fail(fmt.Errorf("dtls self-signed cert: %w", err))
	}
	counted := &countedPacketConn{PacketConn: udp, peer: relayAddr}
	dtlsConn, err := dtls.ClientWithOptions(counted, relayAddr,
		dtls.WithCertificates(cert),
		dtls.WithInsecureSkipVerify(true),
	)
	if err != nil {
		return fail(fmt.Errorf("dtls handshake: %w", err))
	}
	cleanup = append(cleanup, dtlsConn.Close)
	if err := dtlsConn.HandshakeContext(ctx); err != nil {
		lg.Warn().Uint64("udp_sent", counted.sent.Load()).Uint64("udp_received", counted.received.Load()).
			Uint64("peer_received", counted.peerReceived.Load()).
			Uint64("foreign_received", counted.foreignReceived.Load()).
			Uint64("peer_dtls_handshake", counted.peerHandshake.Load()).
			Uint64("peer_dtls_alert", counted.peerAlert.Load()).
			Uint64("peer_other", counted.peerOther.Load()).
			Uint32("first_outbound_dtls_record", counted.firstOutboundRecord.Load()).
			Str("network", udp.LocalAddr().Network()).Msg("relay DTLS handshake failed")
		return fail(fmt.Errorf("dtls handshake: %w", err))
	}
	lg.Debug().Uint64("udp_sent", counted.sent.Load()).Uint64("peer_received", counted.peerReceived.Load()).
		Uint32("first_outbound_dtls_record", counted.firstOutboundRecord.Load()).Msg("relay dtls handshake complete")

	// 3. SCTP association over the DTLS conn.
	assoc, err := sctp.ClientWithOptions(sctp.WithNetConn(dtlsConn), sctp.WithName("wa-voip"))
	if err != nil {
		return fail(fmt.Errorf("sctp client: %w", err))
	}
	cleanup = append(cleanup, assoc.Close)
	lg.Debug().Msg("relay sctp association established")

	// 4. Pre-negotiated DataChannel id=0. LoggerFactory is required: datachannel
	// does not default it and dereferences it on construction.
	// datachannel.Dial applies the channel type only after a DCEP ACK, which a
	// pre-negotiated channel never gets, so the stream reliability is set here.
	stream, err := assoc.OpenStream(0, sctp.PayloadTypeWebRTCBinary)
	if err != nil {
		return fail(fmt.Errorf("datachannel open stream: %w", err))
	}
	applyMediaReliability(stream)
	dc, err := datachannel.Client(stream, mediaDataChannelConfig())
	if err != nil {
		return fail(fmt.Errorf("datachannel dial: %w", err))
	}
	cleanup = append(cleanup, dc.Close)
	// Disarm the socket watcher before handing the channel to its owner.
	if !stopSetup() || ctx.Err() != nil {
		return fail(ctx.Err())
	}
	lg.Debug().Str("label", DataChannelLabel).Bool("ordered", false).Int("max_retransmits", 0).Msg("relay datachannel open")

	return &RelayMediaChannel{udp: udp, dtlsConn: dtlsConn, assoc: assoc, dc: dc, log: lg}, nil
}

// mediaDataChannelConfig is the relay media DataChannel: pre-negotiated id 0,
// unordered, with no retransmissions. Media is real-time, so a lost or late
// packet is dropped rather than retransmitted or held for ordering.
func mediaDataChannelConfig() *datachannel.Config {
	// Source of truth: WAWebVoipRelayConnectionUtils (WA Web 1057172481) BASE_DATA_CHANNEL_OPTIONS = {negotiated: true, id: 0, ordered: false, maxRetransmits: 0}
	return &datachannel.Config{
		ChannelType:          datachannel.ChannelTypePartialReliableRexmitUnordered,
		ReliabilityParameter: 0,
		Negotiated:           true,
		Label:                DataChannelLabel,
		LoggerFactory:        logging.NewDefaultLoggerFactory(),
	}
}

// reliabilitySetter is the part of *sctp.Stream that sets its delivery mode.
type reliabilitySetter interface {
	SetReliabilityParams(unordered bool, relType byte, relVal uint32)
}

// applyMediaReliability makes a media stream unordered with zero
// retransmissions, matching mediaDataChannelConfig.
func applyMediaReliability(s reliabilitySetter) {
	// Source of truth: WAWebVoipRelayConnectionUtils (WA Web 1057172481) BASE_DATA_CHANNEL_OPTIONS = {negotiated: true, id: 0, ordered: false, maxRetransmits: 0}
	s.SetReliabilityParams(true, sctp.ReliabilityTypeRexmit, 0)
}
