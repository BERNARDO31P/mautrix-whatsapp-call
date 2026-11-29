package connector

import "strings"

// Compose only the fields that are actually available. Never use a LID as a phone number.
func formatDMProfileTopic(about, phone string) string {
	about = strings.TrimSpace(about)
	if phone != "" {
		if about != "" {
			return about + "\n\n\n\n" + phone
		}
		return phone
	}
	if about != "" {
		return about
	}
	return "WhatsApp private chat"
}

func canReplaceDMProfileTopic(current, managed string) bool {
	return current == "WhatsApp private chat" || (managed != "" && current == managed)
}
