//go:build goolm

package prepared

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/admission"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/mediakey"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto"
)

var ErrGoDeviceProfile = errors.New("dedicated Go MatrixRTC device profile is not ready")

// GoDeviceProfile is one already enrolled Go device. It grants no call or
// roster authorization. A call worker needs separate continuous room/device
// sync and media admission; a ready device alone must not advertise calls.
type GoDeviceProfile struct {
	cfg         DedicatedGoEnrollment
	auth        *focus.Authorization
	pin         Pin
	stored      trust.ValidatedDevice
	closed      atomic.Bool
	backupOffer atomic.Pointer[func(RoomBackupGrant, *crypto.InboundGroupSession)]
}

// ConfigureOwnRoomBackup registers the bounded host queue before the
// profile starts accepting calls. The callback must enqueue or decline;
// it must not do network I/O while the local Olm owner is locked.
func (p *GoDeviceProfile) ConfigureOwnRoomBackup(fn func(RoomBackupGrant, *crypto.InboundGroupSession)) error {
	if !p.Live() || fn == nil || !p.backupOffer.CompareAndSwap(nil, &fn) {
		return ErrRoomBackupScope
	}
	return nil
}

func (p *GoDeviceProfile) addOwnRoomBackup(plan *RoomRecipients) {
	if p != nil && plan != nil {
		if f := p.backupOffer.Load(); f != nil {
			plan.backup = *f
		}
	}
}

func (p *GoDeviceProfile) Live() bool {
	return p != nil && !p.closed.Load() && p.cfg.Lease.Live()
}

func (p *GoDeviceProfile) Pin() Pin {
	if p == nil {
		return Pin{}
	}
	return p.pin
}

// Close only retires this profile reference; it does not log out the device,
// stop the Rust fallback, or claim that in-flight packets can be recalled.
func (p *GoDeviceProfile) Close() {
	if p != nil {
		p.closed.Store(true)
		p.backupOffer.Store(nil)
	}
}

func bootstrapProfileTable(ctx context.Context, c DedicatedGoEnrollment) error {
	_, e := c.DB.Exec(ctx, `CREATE TABLE IF NOT EXISTS matrixrtc_go_profile (
		account_id TEXT PRIMARY KEY, homeserver TEXT NOT NULL, user_id TEXT NOT NULL,
		device_id TEXT NOT NULL, fallback_device TEXT NOT NULL, approved_master TEXT NOT NULL,
		signed_device BYTEA NOT NULL
	)`)
	return e
}

// PrepareDeviceProfile is the explicit provisioner's full device phase:
// initial account, existing cross-sign approval, OTKs, then a durable local
// public proof. It does not turn calls on. Runtime uses OpenDeviceProfile.
func PrepareDeviceProfile(ctx context.Context, auth *focus.Authorization, c DedicatedGoEnrollment, recovery RecoveryCredential, otkTarget int) (*GoDeviceProfile, error) {
	if auth == nil || !c.valid(ctx) || c.InitialOnly || otkTarget < 1 || otkTarget > 50 {
		return nil, ErrGoDeviceProfile
	}
	enrolled, e := EnrollDedicatedGoDevice(ctx, auth, c, recovery)
	if e != nil {
		return nil, e
	}
	return finalizeEnrolledGoProfile(ctx, auth, c, enrolled, otkTarget)
}

// FinalizeInitialDeviceProfile writes readiness only for the already
// cross-signed, privately persisted initial Olm identity and then verifies
// that the service can reopen that exact profile.
func FinalizeInitialDeviceProfile(ctx context.Context, auth *focus.Authorization, c DedicatedGoEnrollment, enrolled GoEnrollmentProof, otkTarget int) (*GoDeviceProfile, error) {
	if !c.InitialOnly {
		return nil, ErrGoDeviceProfile
	}
	return finalizeEnrolledGoProfile(ctx, auth, c, enrolled, otkTarget)
}

func finalizeEnrolledGoProfile(ctx context.Context, auth *focus.Authorization, c DedicatedGoEnrollment, enrolled GoEnrollmentProof, otkTarget int) (*GoDeviceProfile, error) {
	if auth == nil || !c.valid(ctx) || otkTarget < 1 || otkTarget > 50 ||
		enrolled.Pin.User != c.User || enrolled.Pin.Device != c.Device || enrolled.Pin.Master != c.ApprovedMaster ||
		!enrolled.Fresh.Proof.Confirmed || !enrolled.Device.OwnerCrossSigned {
		return nil, ErrGoDeviceProfile
	}
	keys, e := ReplenishGoOneTimeKeys(ctx, auth, c, enrolled.Pin, otkTarget)
	if e != nil || keys.ServerCount < 1 {
		return nil, errors.Join(ErrGoDeviceProfile, e)
	}
	active := func() bool { return c.active(ctx) }
	lane, e := auth.OpenDeviceProvisioning(ctx, c.User, c.Device, active)
	if e != nil {
		return nil, e
	}
	current, e := lane.OwnKeys(ctx)
	if e != nil {
		return nil, e
	}
	if fresh, e := trust.Check(enrolled.Device, current); e != nil || !fresh.Same(enrolled.Fresh) {
		return nil, ErrGoDeviceProfile
	}
	id := lane.Identity()
	e = func() error {
		c.Owner.Lock()
		defer c.Owner.Unlock()
		return c.DB.DoTxn(ctx, nil, func(tx context.Context) error {
			if !c.active(tx) {
				return ErrGoDeviceProfile
			}
			store := c.store()
			device, e := store.FindDeviceID(tx)
			if e != nil || string(device) != c.Device {
				return ErrGoDeviceProfile
			}
			a, e := store.GetAccount(tx)
			if e != nil || !sameAccount(a, enrolled.Pin) {
				return ErrGoDeviceProfile
			}
			if e = bootstrapProfileTable(tx, c); e != nil {
				return ErrGoDeviceProfile
			}
			var home, user, dev, fallback, master string
			var saved []byte
			e = c.DB.QueryRow(tx, `SELECT homeserver,user_id,device_id,fallback_device,approved_master,signed_device
			 FROM matrixrtc_go_profile WHERE account_id=$1`, c.AccountID).Scan(&home, &user, &dev, &fallback, &master, &saved)
			switch {
			case e == nil:
				if home != id.Homeserver || user != c.User || dev != c.Device || fallback != c.FallbackDevice ||
					!wireKey(master, c.ApprovedMaster) {
					return ErrGoDeviceProfile
				}
				old := trust.ValidatedDevice{User: user, Device: dev, MasterKey: master, SignedDevice: json.RawMessage(saved), OwnerCrossSigned: true}
				if proof, e := trust.Check(old, current); e != nil || !proof.Same(enrolled.Fresh) {
					return ErrGoDeviceProfile
				}
			case errors.Is(e, sql.ErrNoRows):
				if _, e = c.DB.Exec(tx, `INSERT INTO matrixrtc_go_profile
					(account_id,homeserver,user_id,device_id,fallback_device,approved_master,signed_device)
					VALUES ($1,$2,$3,$4,$5,$6,$7)`, c.AccountID, id.Homeserver, c.User, c.Device, c.FallbackDevice,
					enrolled.Device.MasterKey, []byte(enrolled.Device.SignedDevice)); e != nil {
					return ErrGoDeviceProfile
				}
			default:
				return ErrGoDeviceProfile
			}
			if !c.active(tx) {
				return ErrGoDeviceProfile
			}
			return nil
		})
	}()
	if e != nil {
		return nil, e
	}
	return OpenDeviceProfile(ctx, auth, c)
}

// OpenDeviceProfile is read-only with respect to the server, account and
// recovery. It cannot auto-create or repair anything on a cold start.
func OpenDeviceProfile(ctx context.Context, auth *focus.Authorization, c DedicatedGoEnrollment) (*GoDeviceProfile, error) {
	if auth == nil || !c.valid(ctx) {
		return nil, ErrGoDeviceProfile
	}
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	var home, user, device, fallback, master string
	var document []byte
	c.Owner.Lock()
	e := c.DB.QueryRow(ctx, `SELECT homeserver,user_id,device_id,fallback_device,approved_master,signed_device
		FROM matrixrtc_go_profile WHERE account_id=$1`, c.AccountID).Scan(&home, &user, &device, &fallback, &master, &document)
	c.Owner.Unlock()
	if e != nil || !c.active(ctx) || user != c.User || device != c.Device || fallback != c.FallbackDevice ||
		!wireKey(master, c.ApprovedMaster) || len(document) == 0 || len(document) > 16<<10 {
		return nil, ErrGoDeviceProfile
	}
	lane, e := auth.OpenDeviceProvisioning(ctx, user, device, func() bool { return c.active(ctx) })
	if e != nil || lane.Identity().Homeserver != home {
		return nil, errors.Join(ErrGoDeviceProfile, e)
	}
	server, e := lane.OwnKeys(ctx)
	saved := trust.ValidatedDevice{User: user, Device: device, MasterKey: master, SignedDevice: json.RawMessage(document), OwnerCrossSigned: true}
	if e != nil {
		return nil, e
	}
	fresh, e := trust.Check(saved, server)
	if e != nil || !fresh.Proof.Confirmed || !c.active(ctx) {
		return nil, ErrGoDeviceProfile
	}
	pin := Pin{User: user, Device: device, Signing: fresh.Proof.SigningKey, Identity: fresh.Proof.IdentityKey, Master: c.ApprovedMaster}
	c.Owner.Lock()
	store := c.store()
	d, devErr := store.FindDeviceID(ctx)
	a, accErr := store.GetAccount(ctx)
	c.Owner.Unlock()
	if devErr != nil || accErr != nil || string(d) != c.Device || !sameAccount(a, pin) || !c.active(ctx) {
		return nil, ErrGoDeviceProfile
	}
	c.PickleKey = append([]byte(nil), c.PickleKey...)
	return &GoDeviceProfile{cfg: c, auth: auth, pin: pin, stored: saved}, nil
}

// RefreshOwnIdentity checks the enrolled root and exact device through a
// device-authenticated read, without changing stored trust or crypto state.
func (p *GoDeviceProfile) RefreshOwnIdentity(ctx context.Context, current func() bool) error {
	if !p.Live() || ctx == nil || ctx.Err() != nil || current == nil || !current() {
		return ErrGoDeviceProfile
	}
	active := func() bool { return p.Live() && ctx.Err() == nil && current() }
	lane, e := p.auth.OpenDeviceProvisioning(ctx, p.pin.User, p.pin.Device, active)
	if e != nil {
		return e
	}
	keys, e := lane.OwnKeys(ctx)
	if e != nil {
		return e
	}
	proof, e := trust.Check(p.stored, keys)
	if e != nil || !proof.Proof.Confirmed || !active() {
		return errors.Join(ErrGoDeviceProfile, e)
	}
	return nil
}

// WithOlm uses one freshly loaded, device-serialized SDK store per scoped
// operation. Do not retain the machine after this callback. Reopening each
// time prevents reading a ratchet/OTK cache from before a concurrent inbox
// transaction. The callback must not reenter this device owner.
func (p *GoDeviceProfile) WithOlm(ctx context.Context, state crypto.StateStore, use func(context.Context, *crypto.OlmMachine) error) error {
	if !p.Live() || ctx == nil || ctx.Err() != nil || state == nil || use == nil {
		return ErrGoDeviceProfile
	}
	active := func() bool { return p.Live() && ctx.Err() == nil }
	lane, e := p.auth.OpenDeviceProvisioning(ctx, p.pin.User, p.pin.Device, active)
	if e != nil {
		return e
	}
	raw, e := lane.OwnKeys(ctx)
	if e != nil {
		return e
	}
	proof, e := trust.Check(p.stored, raw)
	if e != nil || !active() {
		return ErrGoDeviceProfile
	}
	client, e := lane.NewScopedSDKClient()
	if e != nil {
		return e
	}
	p.cfg.Owner.Lock()
	defer p.cfg.Owner.Unlock()
	// This wrapper makes the lease check include the profile's lifetime.
	machine, e := LoadVerified(ctx, client, p.auth, profileCryptoStore{Store: p.cfg.store(), document: p.stored.SignedDevice}, state, profileLease(active), p.pin, proof)
	if e != nil {
		return e
	}
	defer machine.Destroy()
	if !active() {
		return ErrGoDeviceProfile
	}
	e = use(ctx, machine)
	if !active() {
		return errors.Join(ErrGoDeviceProfile, e)
	}
	return e
}

type profileCryptoStore struct {
	crypto.Store
	document json.RawMessage
}

func (p profileCryptoStore) localDeviceDocument() json.RawMessage { return p.document }

type profileLease func() bool

func (l profileLease) Live() bool { return l != nil && l() }

// OpenRoomKeyInbox is a durable input boundary for the profile's same Go
// account owner. It has no implicit classification of keys or participants.
func (p *GoDeviceProfile) OpenRoomKeyInbox(ctx context.Context, resolver RoomKeyResolver) (*SQLRoomKeyInbox, error) {
	if !p.Live() {
		return nil, ErrGoDeviceProfile
	}
	return OpenSQLRoomKeyInbox(ctx, p.cfg.DB, p.cfg.Owner, p.cfg.AccountID, p.cfg.PickleKey, p.pin, profileLease(p.Live), resolver)
}

// OpenRTCInbox extends the same verified owner with explicitly admitted
// media bindings and a definitive retired-generation oracle.
func (p *GoDeviceProfile) OpenRTCInbox(ctx context.Context, resolver RoomKeyResolver, retired func([16]byte) bool) (*SQLRoomKeyInbox, error) {
	if !p.Live() {
		return nil, ErrGoDeviceProfile
	}
	return OpenSQLRTCInbox(ctx, p.cfg.DB, p.cfg.Owner, p.cfg.AccountID, p.cfg.PickleKey, p.pin, profileLease(p.Live), resolver, retired)
}

// SendMediaKey opens the verified transaction-fresh crypto store for one
// exact active recipient. It does not mark sender distribution or activate.
func (p *GoDeviceProfile) SendMediaKey(ctx context.Context, state crypto.StateStore, scope *mediakey.Scope, request MediaKeyDelivery) error {
	if !p.Live() {
		return ErrGoDeviceProfile
	}
	return p.WithOlm(ctx, state, func(work context.Context, m *crypto.OlmMachine) error {
		return SendPreparedMediaKey(work, m, p.auth, profileLease(p.Live), p.pin, scope, request)
	})
}

// MatchDecline decrypts a locally observed response using the same exact
// profile as the invite owner. It never treats timeout or plaintext as
// the verified caller's explicit choice.
func (p *GoDeviceProfile) MatchDecline(ctx context.Context, state crypto.StateStore, scope DirectDeclineScope, v ObservedRoomControl, now time.Time) (bool, error) {
	var matched bool
	e := p.WithOlm(ctx, state, func(work context.Context, m *crypto.OlmMachine) error {
		var e error
		matched, e = MatchEncryptedDecline(work, m, profileLease(p.Live), p.pin, scope, v, now)
		return e
	})
	return matched && e == nil, e
}

// VerifyDirectAudience fetches a current complete joined_members response
// before a direct ring. Named sliding-sync selectors are not a substitute
// for checking that no other chat-room member would receive a direct ring.
func (p *GoDeviceProfile) VerifyDirectAudience(ctx context.Context, room, expected, bridgeBot string, current func() bool) error {
	if !p.Live() || ctx == nil || ctx.Err() != nil || current == nil || !current() {
		return ErrGoDeviceProfile
	}
	active := func() bool { return p.Live() && current() && ctx.Err() == nil }
	if _, e := p.auth.OpenDeviceProvisioning(ctx, p.pin.User, p.pin.Device, active); e != nil {
		return e
	}
	joined, e := p.auth.ReadJoinedUsers(ctx, room, active)
	if e != nil {
		return e
	}
	if !active() || !admission.ExclusiveDM(joined, expected, p.pin.User, bridgeBot) {
		return ErrGoDeviceProfile
	}
	return nil
}
