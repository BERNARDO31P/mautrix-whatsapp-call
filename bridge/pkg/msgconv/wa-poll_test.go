// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package msgconv

import (
	"context"
	"testing"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
)

func TestFailedPollFallbackKeepsEventMetadataSeparate(t *testing.T) {
	converter := &MessageConverter{}
	portal := &bridgev2.Portal{Portal: &database.Portal{}}
	intent := struct{ bridgev2.MatrixAPI }{}
	msg := &waE2E.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{}}
	convert := func(chat types.JID, device uint16, backfill bool) *bridgev2.ConvertedMessagePart {
		info := &types.MessageInfo{MessageSource: types.MessageSource{
			Chat: chat, Sender: types.JID{User: "12345", Server: types.DefaultUserServer, Device: device},
		}}
		return converter.ToMatrix(context.Background(), portal, nil, intent, msg, msg, info, false, false, backfill, nil).Parts[0]
	}
	broadcast := convert(types.NewJID("12345", types.BroadcastServer), 2, false)
	direct := convert(types.NewJID("67890", types.DefaultUserServer), 7, true)
	if !broadcast.DontBridge || !direct.DontBridge {
		t.Fatal("invalid votes must still be suppressed")
	}
	if broadcast == direct || broadcast.Content == direct.Content || broadcast.DBMetadata == direct.DBMetadata {
		t.Fatal("separate poll conversions share mutable fallback state")
	}
	if broadcast.DBMetadata.(*waid.MessageMetadata).SenderDeviceID != 2 || direct.DBMetadata.(*waid.MessageMetadata).SenderDeviceID != 7 {
		t.Fatal("conversion lost the per-event device identity")
	}
	const provenance = "fi.mau.whatsapp.source_broadcast_list"
	if broadcast.Extra[provenance] == nil || direct.Extra[provenance] != nil ||
		direct.DBMetadata.(*waid.MessageMetadata).BroadcastListJID != nil {
		t.Fatal("ordinary backfill inherited broadcast provenance")
	}
}
