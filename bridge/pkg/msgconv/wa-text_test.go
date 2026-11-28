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
	"testing"
	"unicode/utf8"
)

func TestTruncateUTF8(t *testing.T) {
	for _, tc := range []struct {
		text  string
		limit int
		want  string
	}{
		{"abc", 2, "ab"},
		{"aüö", 2, "a"},
		{"aüö", 3, "aü"},
		{"a🌍b", 4, "a"},
		{"a🌍b", 5, "a🌍"},
		{"🌍", 0, ""},
		{"ü", 2, "ü"},
		{"ü", 3, "ü"},
	} {
		got := truncateUTF8(tc.text, tc.limit)
		if got != tc.want || !utf8.ValidString(got) || len(got) > tc.limit {
			t.Errorf("truncateUTF8(%q, %d) = %q, want %q", tc.text, tc.limit, got, tc.want)
		}
	}
}
