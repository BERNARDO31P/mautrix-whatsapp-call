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

package connector

import "testing"

func TestObfuscateAnalyticsPhone(t *testing.T) {
	for _, tc := range []struct{ phone, want string }{
		{"123456789", "+1-3414098448-89"},
		{"12", "redacted-3597543487"},
	} {
		if got := obfuscateAnalyticsPhone("@test:example.org", tc.phone); got != tc.want {
			t.Errorf("unexpected masked identifier: got %q, want %q", got, tc.want)
		}
	}
}
