package mediakey

import (
	"crypto/sha256"
	"encoding/base64"

	"maunium.net/go/mautrix/crypto/canonicaljson"
)

// IdentityMSC4195 derives the unpadded standard-base64 identity for this
// participant. The authorization endpoint and the client must hash exactly
// the same compact Matrix canonical JSON, including non-ASCII member IDs.
func IdentityMSC4195(sender, memberID string) (string, error) {
	return hashArray(sender, memberID)
}

func RoomAliasMSC4195(room, slot string) (string, error) {
	return hashArray(room, slot)
}

func hashArray(first, second string) (string, error) {
	canonical, err := canonicaljson.Marshal([]string{first, second})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return base64.RawStdEncoding.EncodeToString(sum[:]), nil
}

func IdentityLegacy(sender, device string) string { return sender + ":" + device }
