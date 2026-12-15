//go:build goolm

package prepared

import (
	"context"
	"encoding/base64"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/id"
)

var ErrRemoteDevice = errors.New("exact MatrixRTC recipient has no current independent device approval")

func (p *GoDeviceProfile) QueryDeviceKeys(ctx context.Context, user string) ([]byte, error) {
	if !p.Live() || ctx == nil || ctx.Err() != nil {
		return nil, ErrRemoteDevice
	}
	out, e := p.auth.QueryDeviceKeys(ctx, user)
	if e != nil || !p.Live() || ctx.Err() != nil {
		return nil, errors.Join(ErrRemoteDevice, e, ctx.Err())
	}
	return out, nil
}

// VerifyAndStoreRemote holds neither the device-owner lock nor a transaction
// while querying the server or the independent trust store. Only the single
// exact already-approved device is imported, never a server-furnished list.
func (p *GoDeviceProfile) VerifyAndStoreRemote(ctx context.Context, trusted trust.Store, user, device string, current func() bool) (trust.Result, error) {
	if !p.Live() || ctx == nil || ctx.Err() != nil || current == nil || !current() || user == p.pin.User || device == "*" {
		return trust.Result{}, ErrRemoteDevice
	}
	fresh, e := trust.Refresh(ctx, p, trusted, user, device)
	if e != nil || !fresh.Proof.Confirmed || !current() {
		return trust.Result{}, errors.Join(ErrRemoteDevice, e)
	}
	e = p.storeRemoteGroup(ctx, []admission.DeviceProof{fresh.Proof}, current)
	if e != nil {
		return trust.Result{}, e
	}
	return fresh, nil
}

// VerifyAndStoreGroupPeers makes one exact bounded request for an already
// approved group audience on this profile. Store neither a partial
// response nor any extra devices returned by the homeserver.
func (p *GoDeviceProfile) VerifyAndStoreGroupPeers(ctx context.Context, trusted trust.Store, peers []admission.DeviceProof, current func() bool) (map[string]trust.Result, error) {
	if !p.Live() || ctx == nil || ctx.Err() != nil || trusted == nil || current == nil || !current() ||
		len(peers) == 0 || len(peers) > 33 {
		return nil, ErrRemoteDevice
	}
	peers = append([]admission.DeviceProof(nil), peers...)
	query := make(map[string]string, len(peers))
	saved := make([]trust.ValidatedDevice, 0, len(peers))
	for _, peer := range peers {
		if !peer.Confirmed || peer.User == p.pin.User || peer.User == "" || peer.Device == "" || peer.Device == "*" ||
			query[peer.User] != "" || ctx.Err() != nil || !current() {
			return nil, ErrRemoteDevice
		}
		record, e := trusted.ReadValidatedDevice(ctx, peer.User, peer.Device)
		if e != nil || record.User != peer.User || record.Device != peer.Device || !current() {
			return nil, errors.Join(ErrRemoteDevice, e)
		}
		query[peer.User] = peer.Device
		saved = append(saved, record)
	}
	raw, e := p.auth.QueryExactDeviceKeys(ctx, query, func() bool { return p.Live() && current() })
	if e != nil || !p.Live() || !current() {
		return nil, errors.Join(ErrRemoteDevice, e)
	}
	verified, e := trust.CheckBatch(saved, raw)
	if e != nil {
		return nil, errors.Join(ErrRemoteDevice, e)
	}
	for _, peer := range peers {
		if verified[peer.User].Proof != peer {
			return nil, ErrRemoteDevice
		}
	}
	if e = p.storeRemoteGroup(ctx, peers, current); e != nil {
		return nil, e
	}
	return verified, nil
}

func (p *GoDeviceProfile) storeRemoteGroup(ctx context.Context, verified []admission.DeviceProof, current func() bool) error {
	with := p.cfg.store()
	public := base64.RawStdEncoding
	p.cfg.Owner.Lock()
	defer p.cfg.Owner.Unlock()
	live := func() bool { return ctx.Err() == nil && p.Live() && current() }
	if !live() {
		return ErrRemoteDevice
	}
	e := p.cfg.DB.DoTxn(ctx, nil, func(tx context.Context) error {
		for _, fresh := range verified {
			if !live() || tx.Err() != nil {
				return ErrRemoteDevice
			}
			claimed := &id.Device{UserID: id.UserID(fresh.User), DeviceID: id.DeviceID(fresh.Device),
				IdentityKey: id.Curve25519(public.EncodeToString(fresh.IdentityKey[:])),
				SigningKey:  id.Ed25519(public.EncodeToString(fresh.SigningKey[:])), Trust: id.TrustStateVerified}
			old, e := with.GetDevice(tx, claimed.UserID, claimed.DeviceID)
			if e != nil {
				return e
			}
			if old != nil {
				// Never rebind existing Olm receipts to a modified
				// device, even if a second device is otherwise valid.
				if old.Deleted || old.Trust == id.TrustStateBlacklisted || old.SigningKey != claimed.SigningKey || old.IdentityKey != claimed.IdentityKey {
					return ErrRemoteDevice
				}
				continue
			}
			if e = with.PutDevice(tx, claimed.UserID, claimed); e != nil {
				return e
			}
		}
		if !live() {
			return ErrRemoteDevice
		}
		return tx.Err()
	})
	if e != nil || !live() {
		return errors.Join(ErrRemoteDevice, e, ctx.Err())
	}
	return nil
}

func (p *GoDeviceProfile) DiscoverRTC(ctx context.Context, targetFlow focus.Flow, current func() bool) (focus.RTCCapabilities, focus.Target, focus.LocalPolicy, error) {
	if !p.Live() || ctx == nil || ctx.Err() != nil || current == nil || !current() {
		return focus.RTCCapabilities{}, focus.Target{}, focus.LocalPolicy{}, ErrGoDeviceProfile
	}
	owned := func() bool { return p.Live() && ctx.Err() == nil && current() }
	c, e := p.auth.ReadRTCCapabilities(ctx, owned)
	if e != nil {
		return c, focus.Target{}, focus.LocalPolicy{}, e
	}
	t, policy, e := p.auth.DiscoverRTCTransport(ctx, targetFlow, owned)
	if e != nil || !owned() {
		return c, focus.Target{}, focus.LocalPolicy{}, errors.Join(ErrGoDeviceProfile, e)
	}
	return c, t, policy, nil
}

// MatchDeclines uses one transaction-fresh crypto actor per bounded feed
// range. Ordinary unrelated users do not trigger a network key query.
func (p *GoDeviceProfile) MatchDeclines(ctx context.Context, state crypto.StateStore, scope DirectDeclineScope, observed []ObservedRoomControl, now time.Time) (bool, error) {
	if len(observed) > maxRoomControls {
		return false, ErrRoomControlGap
	}
	need := false
	for _, o := range observed {
		if o.EncryptedFrom(scope.Callee.User) {
			need = true
			break
		}
	}
	if !need {
		return false, nil
	}
	var matched bool
	e := p.WithOlm(ctx, state, func(task context.Context, m *crypto.OlmMachine) error {
		for _, o := range observed {
			if !o.EncryptedFrom(scope.Callee.User) {
				continue
			}
			ok, e := MatchEncryptedDecline(task, m, profileLease(p.Live), p.pin, scope, o, now)
			if e != nil {
				return e
			}
			if ok {
				matched = true
				return nil
			}
		}
		return nil
	})
	return matched, e
}
