//go:build goolm

package prepared

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"maunium.net/go/mautrix/crypto/goolm/account"
	"maunium.net/go/mautrix/id"
)

var ErrOneTimeKeys = errors.New("Go MatrixRTC one-time key inventory is uncertain or exhausted")

// Keep maintenance serialization distinct from media/room Olm lanes.
var otkLanes = func() (out [256]chan struct{}) {
	for i := range out {
		out[i] = make(chan struct{}, 1)
	}
	return
}()

func enterOTKLane(ctx context.Context, c DedicatedGoEnrollment) (func(), error) {
	hash := sha256.Sum256([]byte(c.User + "\x00" + c.Device + "\x00" + c.AccountID))
	lane := otkLanes[hash[0]]
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case lane <- struct{}{}:
		if e := ctx.Err(); e != nil {
			<-lane
			return nil, e
		}
		return func() { <-lane }, nil
	}
}

type OTKResult struct {
	ServerCount     int
	Reserved        int
	UploadConfirmed bool
}

// reserveOTKs writes fresh unpublished keys into the private account and
// records them as never-to-be-offered-again BEFORE any server write. This is
// not a claim that the server ever saw the keys. Even if a response is lost
// after a remote claim, a later run must never reintroduce the same OTK IDs.
func (c DedicatedGoEnrollment) reserveOTKs(ctx context.Context, lane focus.DeviceInboxIdentity, pin Pin, serverCount, target int) (map[string]json.RawMessage, error) {
	var result map[string]json.RawMessage
	e := c.DB.DoTxn(ctx, nil, func(tx context.Context) error {
		var home, user, device, fallback, root string
		if e := c.DB.QueryRow(tx, `SELECT homeserver,user_id,device_id,fallback_device,approved_master
			FROM matrixrtc_go_enrollment WHERE account_id=$1`, c.AccountID).Scan(&home, &user, &device, &fallback, &root); e != nil || home != lane.Homeserver || user != c.User || device != c.Device ||
			fallback != c.FallbackDevice || !wireKey(root, c.ApprovedMaster) {
			return ErrOneTimeKeys
		}
		store := c.store()
		d, e := store.FindDeviceID(tx)
		if e != nil || string(d) != c.Device {
			return ErrOneTimeKeys
		}
		a, e := store.GetAccount(tx)
		if e != nil || !sameAccount(a, pin) || !c.active(tx) {
			return ErrOneTimeKeys
		}
		raw, ok := a.Internal.(*account.Account)
		if !ok || raw.NumFallbackKeys != 0 || serverCount > len(raw.OTKeys) {
			return ErrOneTimeKeys
		}
		unpublished, e := raw.OneTimeKeys()
		if e != nil || len(unpublished) != 0 {
			return ErrOneTimeKeys
		}
		n := target - serverCount
		if n <= 0 {
			return nil
		}
		// GenOneTimeKeys would silently evict old keys beyond its private
		// capacity. Some "missing" server keys may have been claimed and
		// still need to decrypt not-yet-delivered Olm pre-key messages.
		free := int(raw.MaxNumberOfOneTimeKeys()) - len(raw.OTKeys)
		n = min(n, free)
		if n <= 0 || uint64(raw.NextOneTimeKeyID)+uint64(n) > math.MaxUint32 {
			return ErrOneTimeKeys
		}
		if raw.GenOneTimeKeys(uint(n)) != nil {
			return ErrOneTimeKeys
		}
		batch, e := raw.OneTimeKeys()
		if e != nil || len(batch) != n {
			return ErrOneTimeKeys
		}
		result = make(map[string]json.RawMessage, n)
		for key, v := range batch {
			body := map[string]any{"key": v}
			sig, e := a.SignJSON(body)
			if e != nil {
				return ErrOneTimeKeys
			}
			body["signatures"] = map[string]map[string]string{c.User: {"ed25519:" + c.Device: sig}}
			line, e := json.Marshal(body)
			if e != nil {
				return ErrOneTimeKeys
			}
			result["signed_curve25519:"+key] = line
		}
		raw.MarkKeysAsPublished()
		if store.PutAccount(tx, a) != nil || !c.active(tx) {
			return ErrOneTimeKeys
		}
		return nil
	})
	if e != nil {
		return nil, errors.Join(ErrOneTimeKeys, e)
	}
	return result, nil
}

// ReplenishGoOneTimeKeys is separately callable after the new Go device was
// independently cross-signed. The matching device and its full private
// inventory are checked before each batch; the Rust fallback is untouched.
func ReplenishGoOneTimeKeys(ctx context.Context, auth *focus.Authorization, c DedicatedGoEnrollment, pin Pin, target int) (OTKResult, error) {
	var result OTKResult
	if auth == nil || !c.valid(ctx) || pin.User != c.User || pin.Device != c.Device || pin.Master != c.ApprovedMaster ||
		pin.Signing == ([32]byte{}) || pin.Identity == ([32]byte{}) || target < 1 || target > 50 {
		return result, ErrOneTimeKeys
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	unlock, e := enterOTKLane(ctx, c)
	if e != nil {
		return result, e
	}
	defer unlock()
	// Remote checks and uploads must not block the live Olm inbox,
	// which shares Owner for short SQLite transactions only.
	active := func() bool { return c.active(ctx) }
	lane, e := auth.OpenDeviceProvisioning(ctx, c.User, c.Device, active)
	if e != nil {
		return result, e
	}
	before, e := lane.OwnKeys(ctx)
	if e != nil {
		return result, e
	}
	proof, e := trust.InspectEnrollmentDevice(trust.EnrollmentOwner{User: c.User, Device: c.Device, Signing: pin.Signing, Identity: pin.Identity, Master: pin.Master}, before)
	if e != nil || !proof.AlreadySigned() {
		return result, errors.Join(ErrOneTimeKeys, e)
	}
	count, e := lane.OwnOneTimeKeyCount(ctx)
	if e != nil {
		return result, e
	}
	result.ServerCount = count
	c.Owner.Lock()
	keys, e := c.reserveOTKs(ctx, lane.Identity(), pin, count, target)
	c.Owner.Unlock()
	if e != nil {
		return result, e
	}
	if len(keys) == 0 {
		return result, nil
	}
	result.Reserved = len(keys)
	enc := id.Ed25519(base64.RawStdEncoding.EncodeToString(pin.Signing[:]))
	count, e = lane.UploadOwnOneTimeKeys(ctx, enc, keys)
	if e != nil {
		return result, errors.Join(ErrOneTimeKeys, e)
	}
	result.ServerCount, result.UploadConfirmed = count, true
	// Server count can fall during the request because another Matrix
	// client legitimately claims a key. That does not justify a repeat.
	return result, nil
}

// MaintainOneTimeKeys uses only the already bound device session. The
// profile owner never needs native credentials or a new Matrix login.
func (p *GoDeviceProfile) MaintainOneTimeKeys(ctx context.Context, target int) error {
	if ctx == nil || ctx.Err() != nil || !p.Live() {
		return ErrOneTimeKeys
	}
	_, e := ReplenishGoOneTimeKeys(ctx, p.auth, p.cfg, p.pin, target)
	return e
}
