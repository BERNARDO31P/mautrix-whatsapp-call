package msgconv

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestFormatSpoilerText(t *testing.T) {
	got := formatSpoilerText("<b>&\nsecret")
	want := "<span data-mx-spoiler>&lt;b&gt;&amp;<br>secret</span>"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestFormatSpoilerTextTruncation(t *testing.T) {
	for _, input := range []string{strings.Repeat("&", 10000), strings.Repeat("ü", 30000), strings.Repeat("\n", 15000)} {
		got := formatSpoilerText(input)
		if len(got) > 40000 || !utf8.ValidString(got) || !strings.HasSuffix(got, "[long message cut off]</span>") {
			t.Fatalf("invalid truncated spoiler, length %d", len(got))
		}
	}
}
