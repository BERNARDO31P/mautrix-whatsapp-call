package focus

import (
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

// LocalPolicy restricts a dedicated bridge account to deployment-owned LiveKit
// routes. An event or token response cannot add another accepted origin.
type LocalPolicy struct {
	serverName string
	serviceURL string
	sfuURL     string
}

func NewLocalPolicy(serverName string) (LocalPolicy, error) {
	bad := errors.New("invalid configured MatrixRTC server name")
	if serverName == "" || strings.ContainsAny(serverName, "/\\@?#%") ||
		strings.IndexFunc(serverName, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return LocalPolicy{}, bad
	}
	host, err := url.Parse("https://" + serverName)
	if err != nil || host.Host != serverName || host.Hostname() == "" || host.User != nil || host.Path != "" {
		return LocalPolicy{}, bad
	}
	if strings.Contains(serverName, ":") {
		if strings.HasPrefix(serverName, "[") && strings.HasSuffix(serverName, "]") {
			if ip := net.ParseIP(host.Hostname()); ip == nil || ip.To4() != nil {
				return LocalPolicy{}, bad
			}
		} else {
			name, port, splitErr := net.SplitHostPort(serverName)
			if splitErr != nil || name == "" || strings.Contains(name, ":") && net.ParseIP(name) == nil {
				return LocalPolicy{}, bad
			}
			if n, parseErr := strconv.ParseUint(port, 10, 16); parseErr != nil || n == 0 {
				return LocalPolicy{}, bad
			}
		}
	}
	return LocalPolicy{serverName: serverName, serviceURL: "https://" + serverName + "/livekit/jwt", sfuURL: "wss://" + serverName + "/livekit/sfu"}, nil
}

func (p LocalPolicy) AllowsJWTService(serviceURL string) bool {
	return p.serviceURL != "" && strings.TrimRight(serviceURL, "/") == p.serviceURL
}

func (p LocalPolicy) AllowsAdvertisedSFU(serverName, sfuURL string) bool {
	return p.serverName != "" && serverName == p.serverName && p.AllowsReturnedSFU(sfuURL)
}

func (p LocalPolicy) AllowsReturnedSFU(sfuURL string) bool {
	return p.sfuURL != "" && strings.TrimRight(sfuURL, "/") == p.sfuURL
}
