package connector

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

const (
	rtcColdLookupBudget = 1800 * time.Millisecond
	rtcColdLookupLimit  = 8
	rtcMSCLeaveLimit    = 512
	rtcReferenceSkew    = 5 * time.Second
)

type rtcMSCMemberKey struct {
	room, slot, sender, device, member string
}

type rtcReferencedEventGetter func(context.Context, id.RoomID, id.EventID) (*event.Event, error)

func rtcEventDeviceKeys(evt *event.Event) (signing, identity string, ok bool) {
	if evt == nil || rtcTrustedDevice(evt) == "" {
		return "", "", false
	}
	keys := evt.Mautrix.TrustSource
	signing, identity = string(keys.SigningKey), string(keys.IdentityKey)
	if !rtcwire.ValidDeviceKey(signing) || !rtcwire.ValidDeviceKey(identity) {
		return "", "", false
	}
	return signing, identity, true
}

func (wa *WhatsAppConnector) rememberRTCMSCWithdrawalLocked(key rtcMSCMemberKey, now time.Time) {
	if key.room == "" || key.slot != matrixRTCSlotDefault || key.sender == "" || key.device == "" ||
		key.member == "" || len(key.member) > 512 || strings.ContainsAny(key.member, "\x00\r\n") {
		return
	}
	if wa.rtcMSCWithdrawals == nil {
		wa.rtcMSCWithdrawals = make(map[rtcMSCMemberKey]time.Time)
	}
	expires := now.Add(rtcMemberLifetime + rtcReferenceSkew)
	if _, known := wa.rtcMSCWithdrawals[key]; !known && len(wa.rtcMSCWithdrawals) >= rtcMSCLeaveLimit {
		// Do not evict a leave and then use an HTTP lookup to resurrect it.
		// Only cold recovery is suspended; already observed joins still
		// use the regular sync/cache and the worker's live admission.
		wa.rtcColdBlockedUntil = expires
		return
	}
	wa.rtcMSCWithdrawals[key] = expires
}

func (wa *WhatsAppConnector) rtcMSCWithdrawnLocked(room string, record rtcMemberRecord, now time.Time) bool {
	return wa.rtcMSCWithdrawals[rtcMSCMemberKey{
		room, record.slotID, record.sender, record.deviceID, record.memberID,
	}].After(now)
}

// decodeColdRTCReference validates the exact encrypted event. /event is not a
// roster read: the worker still independently checks the live join and slot.
func decodeColdRTCReference(invite, member *event.Event, eventID id.EventID, slot string, started, now time.Time) (rtcMemberRecord, bool) {
	if invite == nil || member == nil || invite.RoomID == "" || eventID == "" ||
		member.ID != eventID || member.RoomID != invite.RoomID || member.Sender != invite.Sender ||
		member.StateKey != nil || member.Unsigned.RedactedBecause != nil || member.Unsigned.ElementSoftFailed ||
		(member.Type.Type != rtcMemberStable && member.Type.Type != rtcMemberWire) {
		return rtcMemberRecord{}, false
	}
	signing, identity, trusted := rtcEventDeviceKeys(invite)
	otherSigning, otherIdentity, sameTrust := rtcEventDeviceKeys(member)
	device := rtcTrustedDevice(invite)
	if !trusted || !sameTrust || rtcTrustedDevice(member) != device || signing != otherSigning || identity != otherIdentity {
		return rtcMemberRecord{}, false
	}
	var content rtcMemberContent
	if json.Unmarshal(member.Content.VeryRaw, &content) != nil || content.Application.Type != "m.call" ||
		content.Member.Membership != "join" || content.Member.ID == "" || len(content.Member.ID) > 512 ||
		strings.ContainsAny(content.Member.ID, "\x00\r\n") {
		return rtcMemberRecord{}, false
	}
	key, valid := resolveRTCStickyKey(content.StickyKey, content.UnstableStickyKey)
	canonicalSlot := canonicalMatrixRTCSlotID(content.SlotID)
	if !valid || key != content.Member.ID || canonicalSlot != matrixRTCSlotDefault ||
		(slot != "" && slot != canonicalSlot) {
		return rtcMemberRecord{}, false
	}
	// Reject a historical copy lacking positive expiry metadata. Clamp
	// against both the send time and the start of the actual fetch.
	ttl := member.Unsigned.StickyDurationTTL.Duration
	sent := time.UnixMilli(member.Timestamp)
	if ttl <= 0 || member.Timestamp <= 0 || sent.After(now.Add(rtcReferenceSkew)) || started.After(now) {
		return rtcMemberRecord{}, false
	}
	expires := started.Add(min(ttl, rtcMemberLifetime))
	if byAge := sent.Add(rtcMemberLifetime); byAge.Before(expires) {
		expires = byAge
	}
	if !expires.After(now) {
		return rtcMemberRecord{}, false
	}
	return rtcMemberRecord{
		sticky: true, memberID: content.Member.ID, deviceID: string(device),
		signingKey: signing, identityKey: identity, format: "msc", slotID: canonicalSlot,
		sender: string(member.Sender), expires: expires,
	}, true
}

func (wa *WhatsAppConnector) startColdRTCReference(
	ctx context.Context, invite *event.Event, eventID id.EventID, slot string, get rtcReferencedEventGetter,
) {
	if ctx.Err() != nil || get == nil || invite == nil || invite.RoomID == "" ||
		!strings.HasPrefix(eventID.String(), "$") || len(eventID) > 512 ||
		(slot != "" && slot != matrixRTCSlotDefault) {
		return
	}
	if _, _, trusted := rtcEventDeviceKeys(invite); !trusted {
		return
	}
	started := time.Now()
	room := invite.RoomID.String()
	key := rtcMemberEventKey(room, eventID.String())
	wa.rtcMu.Lock()
	_, alreadyKnown := wa.rtcMembers[key]
	_, inFlight := wa.rtcColdLookups[key]
	if alreadyKnown || inFlight || wa.rtcColdBlockedUntil.After(started) || len(wa.rtcColdLookups) >= rtcColdLookupLimit {
		wa.rtcMu.Unlock()
		return
	}
	if wa.rtcColdLookups == nil {
		wa.rtcColdLookups = make(map[string]struct{})
	}
	wa.rtcColdLookups[key] = struct{}{}
	wa.rtcMu.Unlock()
	go func() {
		defer func() {
			wa.rtcMu.Lock()
			delete(wa.rtcColdLookups, key)
			wa.rtcMu.Unlock()
		}()
		readCtx, cancel := context.WithTimeout(ctx, rtcColdLookupBudget)
		defer cancel()
		member, err := get(readCtx, invite.RoomID, eventID)
		if err != nil || readCtx.Err() != nil {
			return
		}
		now := time.Now()
		record, ok := decodeColdRTCReference(invite, member, eventID, slot, started, now)
		if !ok {
			return
		}
		wa.rtcMu.Lock()
		defer wa.rtcMu.Unlock()
		now = time.Now()
		if _, observed := wa.rtcMembers[key]; observed || readCtx.Err() != nil || !record.expires.After(now) ||
			wa.rtcColdBlockedUntil.After(now) {
			return
		}
		// Store a matching earlier withdrawal as terminal so this invite
		// needn't wait out its timeout. The shared store rechecks the scope.
		wa.storeRTCMemberLocked(key, record)
	}()
}
