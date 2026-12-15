package msgconv

import (
	"html"
	"strings"
)

const spoilerFallback = "[Spoiler]"

// Bound the escaped text before adding markup, so a long message cannot
// truncate the closing spoiler tag or split an escaped character.
func formatSpoilerText(text string) string {
	const maxEscaped = 38000
	var body strings.Builder
	body.WriteString("<span data-mx-spoiler>")
	for _, r := range text {
		escaped := html.EscapeString(string(r))
		if r == '\n' {
			escaped = "<br>"
		}
		if body.Len()+len(escaped) > maxEscaped {
			body.WriteString("[long message cut off]")
			break
		}
		body.WriteString(escaped)
	}
	body.WriteString("</span>")
	return body.String()
}
