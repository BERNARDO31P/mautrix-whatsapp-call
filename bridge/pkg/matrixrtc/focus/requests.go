package focus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const limitTokenBytes = 32 * 1024

var (
	ErrTokenEndpointUnavailable = errors.New("homeserver does not implement the requested LiveKit token endpoint")
	ErrDelayUnsupported         = errors.New("homeserver does not support or permit this delayed event operation")
	ErrDelayMissing             = errors.New("delay is no longer pending; publication outcome is not proven")
)

// HTTPFailure exposes only stable classifications, never a credential or raw
// response. MatrixCode includes only recognized values used by this adapter.
type HTTPFailure struct {
	Status     int
	MatrixCode string
}

func (e *HTTPFailure) Error() string {
	return fmt.Sprintf("MatrixRTC request rejected (HTTP %d)", e.Status)
}

func (e *HTTPFailure) endpointUnavailable() bool {
	return e.MatrixCode == "M_UNRECOGNIZED" || e.Status == 404 && e.MatrixCode == ""
}

// Homeserver authorization is only used with endpoints built from the
// configured homeserver. Exchange never reuses that token as bearer auth.
type Authorization struct {
	homeserver *Discovery
	local      LocalPolicy
}

func NewAuthorization(homeserver, accessToken string, local LocalPolicy, transport http.RoundTripper) (*Authorization, error) {
	if local.serverName == "" || !validSecret(accessToken) {
		return nil, errors.New("MatrixRTC authorization is not configured")
	}
	matrix, err := NewDiscovery(homeserver, accessToken, transport)
	if err != nil {
		return nil, err
	}
	return &Authorization{homeserver: matrix, local: local}, nil
}

// NewComposeAuthorization allows the fixed private Matrix client-server hop
// without weakening the HTTPS/WSS focus restriction.
func NewComposeAuthorization(accessToken string, local LocalPolicy, transport http.RoundTripper) (*Authorization, error) {
	if local.serverName == "" || !validSecret(accessToken) {
		return nil, errors.New("MatrixRTC authorization is not configured")
	}
	matrix, err := NewComposeDiscovery(accessToken, transport)
	if err != nil {
		return nil, err
	}
	return &Authorization{homeserver: matrix, local: local}, nil
}

func validSecret(value string) bool {
	return value != "" && len(value) <= limitTokenBytes && strings.IndexFunc(value, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}

func validSegment(value string) bool {
	return value != "." && value != ".." && len(value) <= 1024 && validSecret(value)
}

func validRoom(room string) bool {
	return len(room) > 1 && strings.HasPrefix(room, "!") && validSegment(room)
}

func validUser(user string) bool {
	return strings.HasPrefix(user, "@") && strings.Contains(user, ":") && validSegment(user)
}

func (a *Authorization) endpoint(parts ...string) string {
	escaped := make([]string, len(parts))
	for i, part := range parts {
		escaped[i] = url.PathEscape(part)
	}
	return a.homeserver.base.JoinPath(strings.Join(escaped, "/")).String()
}

func (a *Authorization) request(ctx context.Context, method, endpoint string, request any, authorize bool, limit int, operation string) ([]byte, error) {
	return a.requestIfCurrent(ctx, method, endpoint, request, authorize, limit, operation, nil)
}

func (a *Authorization) requestIfCurrent(ctx context.Context, method, endpoint string, request any, authorize bool, limit int, operation string, current func() bool) ([]byte, error) {
	var payload io.Reader
	if request != nil {
		body, err := json.Marshal(request)
		if err != nil {
			return nil, fmt.Errorf("%s request could not be encoded", operation)
		}
		payload = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, payload)
	if err != nil {
		return nil, fmt.Errorf("%s request could not be prepared", operation)
	}
	// These methods send an operation once. In particular, creating a
	// delayed state event does not have an idempotency key.
	req.GetBody = nil
	if request != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authorize {
		req.Header.Set("Authorization", "Bearer "+a.homeserver.token)
	}
	if current != nil && !current() {
		return nil, ErrStalePublication
	}
	response, err := a.homeserver.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%s transport failed; operation outcome is unknown", operation)
	}
	defer response.Body.Close()
	if response.ContentLength > int64(limit) {
		return nil, fmt.Errorf("%s response exceeded the size limit", operation)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, int64(limit)+1))
	if err != nil || len(raw) > limit {
		return nil, fmt.Errorf("%s response could not be read within the size limit", operation)
	}
	var e struct {
		Code *string `json:"errcode"`
	}
	if response.StatusCode == http.StatusNotFound {
		// A definitive Matrix absence must not come from an ambiguous
		// error document (duplicate or case-folded errcode names).
		if strictjson.Decode(raw, &e, false) != nil {
			e.Code = nil
		}
	} else {
		_ = json.Unmarshal(raw, &e)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 || e.Code != nil {
		result := &HTTPFailure{Status: response.StatusCode}
		if e.Code != nil {
			switch *e.Code {
			case "M_UNRECOGNIZED", "M_FORBIDDEN", "M_NOT_FOUND", "M_LIMIT_EXCEEDED", "M_APPSERVICE_LOGIN_UNSUPPORTED":
				result.MatrixCode = *e.Code
			default:
				result.MatrixCode = "M_OTHER"
			}
		}
		return nil, result
	}
	return raw, nil
}

type openID struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	Server      string `json:"matrix_server_name"`
	Expires     uint64 `json:"expires_in"`
}

type SFUToken struct {
	URL string
	JWT string
}

func (SFUToken) String() string   { return "SFUToken(redacted)" }
func (SFUToken) GoString() string { return "SFUToken(redacted)" }

// LegacyToken uses the legacy room alias and device identity. There is
// deliberately no fallback to the homeserver's MSC4195 token route, which
// would mint a different participant identity.
func (a *Authorization) LegacyToken(ctx context.Context, serviceURL, user, room, device string) (SFUToken, error) {
	if !a.local.AllowsJWTService(serviceURL) || !validUser(user) || !validRoom(room) || !validSegment(device) {
		return SFUToken{}, errors.New("legacy MatrixRTC token target or identity is not authorized")
	}
	raw, err := a.request(ctx, http.MethodPost, a.endpoint("_matrix", "client", "v3", "user", user, "openid", "request_token"), struct{}{}, true, limitTokenBytes, "Matrix OpenID")
	if err != nil {
		return SFUToken{}, err
	}
	var oid openID
	if json.Unmarshal(raw, &oid) != nil || !validSecret(oid.AccessToken) ||
		oid.TokenType != "Bearer" || !validSegment(oid.Server) || oid.Expires == 0 {
		return SFUToken{}, errors.New("invalid Matrix OpenID response")
	}
	payload := struct {
		Room   string `json:"room"`
		OpenID openID `json:"openid_token"`
		Device string `json:"device_id"`
	}{room, oid, device}
	raw, err = a.request(ctx, http.MethodPost, strings.TrimRight(serviceURL, "/")+"/sfu/get", payload, false, limitTokenBytes, "LiveKit token")
	if err != nil {
		return SFUToken{}, err
	}
	var response struct {
		URL string `json:"url"`
		JWT string `json:"jwt"`
	}
	if json.Unmarshal(raw, &response) != nil || !validSecret(response.JWT) || !a.local.AllowsReturnedSFU(response.URL) {
		return SFUToken{}, errors.New("invalid or unauthorized LiveKit token response")
	}
	return SFUToken{URL: response.URL, JWT: response.JWT}, nil
}

type Participation struct {
	URL      string `json:"url"`
	RoomID   string `json:"room_id"`
	SlotID   string `json:"slot_id"`
	MemberID string `json:"member_id"`
}

func (p Participation) valid() bool {
	return validRoom(p.RoomID) && validSegment(p.SlotID) && validSegment(p.MemberID)
}

// Features are the capabilities obtained from the configured homeserver's
// /versions response. Stable auth is selected by MSC4195, not by the
// neighboring MSC4143 transport discovery bit.
type Features struct {
	StableMSC4195 bool
}

func (a *Authorization) msc4195Endpoint(features Features, operation string) string {
	if features.StableMSC4195 {
		return a.endpoint("_matrix", "client", "v1", "rtc", "livekit", operation)
	}
	return a.endpoint("_matrix", "client", "unstable", "io.element.msc4195", "rtc", "livekit", operation)
}

func (a *Authorization) HomeserverToken(ctx context.Context, features Features, serverName string, p Participation) (SFUToken, error) {
	if !p.valid() || !a.local.AllowsAdvertisedSFU(serverName, p.URL) {
		return SFUToken{}, errors.New("MSC4195 token target or identity is not authorized")
	}
	payload := struct {
		Participation
		ServerName string `json:"server_name"`
	}{p, serverName}
	raw, err := a.request(ctx, http.MethodPost, a.msc4195Endpoint(features, "get_token"), payload, true, limitTokenBytes, "homeserver LiveKit token")
	if err != nil {
		var status *HTTPFailure
		if errors.As(err, &status) && status.endpointUnavailable() && (status.Status < 200 || status.Status >= 300) {
			return SFUToken{}, errors.Join(ErrTokenEndpointUnavailable, err)
		}
		return SFUToken{}, err
	}
	var response struct {
		JWT string `json:"jwt"`
	}
	if json.Unmarshal(raw, &response) != nil || !validSecret(response.JWT) {
		return SFUToken{}, errors.New("invalid homeserver LiveKit token response")
	}
	// Matrix returns the JWT only. A URL in a response cannot change the
	// destination, even if it names another configured endpoint.
	return SFUToken{URL: p.URL, JWT: response.JWT}, nil
}

func (a *Authorization) DelegateDelayedLeave(ctx context.Context, features Features, p Participation, delayID string) error {
	if !p.valid() || !a.local.AllowsReturnedSFU(p.URL) || !validSegment(delayID) {
		return errors.New("delayed leave cannot be delegated to this focus")
	}
	payload := struct {
		Participation
		DelayID string `json:"delay_id"`
	}{p, delayID}
	raw, err := a.request(ctx, http.MethodPost, a.msc4195Endpoint(features, "delegate_delayed_leave"), payload, true, limitTokenBytes, "delayed leave delegation")
	if err != nil {
		return err
	}
	return requireJSONObject(raw, "delayed leave delegation")
}

func requireJSONObject(raw []byte, operation string) error {
	var data map[string]json.RawMessage
	if json.Unmarshal(raw, &data) != nil || data == nil {
		return fmt.Errorf("invalid %s response", operation)
	}
	return nil
}

const legacyMemberEvent = "org.matrix.msc3401.call.member"

// ArmLegacyLeave is a wire adapter, not ownership or crash recovery. A call
// owner must first durably journal the intended operation and hold its
// room/slot/device lease. A lost response does not justify a second creation.
func (a *Authorization) ArmLegacyLeave(ctx context.Context, room, ownedStateKey string, timeout time.Duration) (string, error) {
	if !validRoom(room) || !validSegment(ownedStateKey) || timeout <= 0 || timeout.Milliseconds() < 1 {
		return "", errors.New("invalid legacy delayed leave parameters")
	}
	u := a.endpoint("_matrix", "client", "v3", "rooms", room, "state", legacyMemberEvent, ownedStateKey)
	query := url.Values{"org.matrix.msc4140.delay": {strconv.FormatInt(timeout.Milliseconds(), 10)}}
	raw, err := a.request(ctx, http.MethodPut, u+"?"+query.Encode(), struct{}{}, true, limitTokenBytes, "legacy delayed leave creation")
	if err != nil {
		return "", classifyDelay(err)
	}
	var reply struct {
		DelayID string `json:"delay_id"`
	}
	if json.Unmarshal(raw, &reply) != nil || !validSegment(reply.DelayID) {
		return "", errors.New("legacy delayed leave creation outcome is unknown")
	}
	return reply.DelayID, nil
}

func (a *Authorization) RestartLegacyLeave(ctx context.Context, delayID string) error {
	return a.updateLegacyLeave(ctx, delayID, "restart")
}

func (a *Authorization) CancelLegacyLeave(ctx context.Context, delayID string) error {
	return a.updateLegacyLeave(ctx, delayID, "cancel")
}

func (a *Authorization) updateLegacyLeave(ctx context.Context, delayID, action string) error {
	if !validSegment(delayID) {
		return errors.New("invalid legacy delayed event ID")
	}
	payload := struct {
		Action string `json:"action"`
	}{action}
	raw, err := a.request(ctx, http.MethodPost, a.endpoint("_matrix", "client", "unstable", "org.matrix.msc4140", "delayed_events", delayID), payload, true, limitTokenBytes, "legacy delayed leave update")
	if err != nil {
		return classifyDelay(err)
	}
	return requireJSONObject(raw, "legacy delayed leave update")
}

func classifyDelay(err error) error {
	var status *HTTPFailure
	if errors.As(err, &status) && (status.Status < 200 || status.Status >= 300) {
		switch {
		case status.MatrixCode == "M_UNRECOGNIZED" || status.MatrixCode == "M_FORBIDDEN":
			return errors.Join(ErrDelayUnsupported, err)
		case status.Status == 404 && status.MatrixCode == "M_NOT_FOUND":
			return errors.Join(ErrDelayMissing, err)
		}
	}
	return err
}

// ReadRoomState obtains the configured homeserver's current room state. No
// local cache is consulted; failure is not represented as an empty room.
func (a *Authorization) ReadRoomState(ctx context.Context, room string) ([]json.RawMessage, error) {
	if !validRoom(room) {
		return nil, errors.New("invalid legacy room state request")
	}
	raw, err := a.request(ctx, http.MethodGet, a.endpoint("_matrix", "client", "v3", "rooms", room, "state"), nil, true, 8*1024*1024, "legacy room state")
	if err != nil {
		return nil, err
	}
	var events []json.RawMessage
	if json.Unmarshal(raw, &events) != nil || events == nil {
		return nil, errors.New("invalid authoritative room state response")
	}
	return events, nil
}

// WithdrawLegacyMembership sends the owned state-key tombstone. The caller
// must subsequently confirm the exact membership is no longer active.
func (a *Authorization) WithdrawLegacyMembership(ctx context.Context, room, ownedStateKey string) error {
	if !validRoom(room) || !validSegment(ownedStateKey) {
		return errors.New("invalid legacy membership withdrawal")
	}
	raw, err := a.request(ctx, http.MethodPut, a.endpoint("_matrix", "client", "v3", "rooms", room, "state", legacyMemberEvent, ownedStateKey), struct{}{}, true, limitTokenBytes, "legacy membership withdrawal")
	if err != nil {
		return err
	}
	var reply struct {
		EventID string `json:"event_id"`
	}
	if json.Unmarshal(raw, &reply) != nil || !validSegment(reply.EventID) {
		return errors.New("legacy membership withdrawal outcome is unknown")
	}
	return nil
}

// QueryDeviceKeys asks the configured homeserver for the current user's key
// bundle. It performs one request; the trust adapter independently validates
// the response against its verified store and must not fall back to a cache.
func (a *Authorization) QueryDeviceKeys(ctx context.Context, user string) ([]byte, error) {
	if !validUser(user) {
		return nil, errors.New("invalid MatrixRTC key-query user")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	payload := struct {
		DeviceKeys map[string][]string `json:"device_keys"`
		Timeout    uint64              `json:"timeout"`
	}{map[string][]string{user: {}}, 4000}
	return a.request(ctx, http.MethodPost, a.endpoint("_matrix", "client", "v3", "keys", "query"), payload, true, 512*1024, "MatrixRTC device key query")
}

// VerifySession checks the exact supplied runtime session using one configured
// Matrix client-server request. It cannot validate a different client's URL
// or token and never falls back to user-only authentication.
func (a *Authorization) VerifySession(ctx context.Context, homeserver, token, user, device string) error {
	if strings.TrimRight(homeserver, "/") != strings.TrimRight(a.homeserver.base.String(), "/") ||
		token != a.homeserver.token || !validUser(user) || !validSegment(device) {
		return errors.New("MatrixRTC session does not match configured authorization")
	}
	raw, err := a.request(ctx, http.MethodGet, a.endpoint("_matrix", "client", "v3", "account", "whoami"), nil, true, limitTokenBytes, "MatrixRTC session verification")
	if err != nil {
		return err
	}
	var own struct {
		User   string `json:"user_id"`
		Device string `json:"device_id"`
		Guest  bool   `json:"is_guest"`
	}
	if strictjson.Decode(raw, &own, false) != nil || own.User != user || own.Device != device || own.Guest {
		return errors.New("MatrixRTC session is not bound to the prepared device")
	}
	return nil
}

// QueryExactDeviceKeys batches only the previously approved user/device
// tuples for this dedicated profile. No wildcard or unconfigured origin is
// used, and a lost local authorization fences the network operation.
func (a *Authorization) QueryExactDeviceKeys(ctx context.Context, peers map[string]string, current func() bool) ([]byte, error) {
	if a == nil || ctx == nil || ctx.Err() != nil || current == nil || !current() || len(peers) == 0 || len(peers) > 33 {
		return nil, ErrScopedDevice
	}
	query := make(map[string][]string, len(peers))
	for user, device := range peers {
		if !validUser(user) || !validSegment(device) || device == "*" {
			return nil, ErrScopedDevice
		}
		query[user] = []string{device}
	}
	bound, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	payload := struct {
		DeviceKeys map[string][]string `json:"device_keys"`
		Timeout    uint64              `json:"timeout"`
	}{query, 4000}
	result, e := a.requestIfCurrent(bound, http.MethodPost, a.endpoint("_matrix", "client", "v3", "keys", "query"), payload, true, 1024*1024, "scoped MatrixRTC group key query", current)
	if e != nil || bound.Err() != nil || !current() {
		return nil, errors.Join(ErrScopedDevice, e, bound.Err())
	}
	return result, nil
}
