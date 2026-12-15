package focus

import (
	"context"
	"net/http"
	"time"
)

// CheckUnkeyedGhostForIssuance checks only the public key state of the
// independently authorized appservice ghost before issuing a login. It does
// not prove a user has never existed or replace the dedicated device checks
// for storage, backup and competing devices.
func (a *Authorization) CheckUnkeyedGhostForIssuance(ctx context.Context, user string, current func() bool) error {
	if a == nil || ctx == nil || ctx.Err() != nil || !validUser(user) || current == nil || !current() {
		return ErrInitialKeyState
	}
	req := struct {
		Keys    map[string][]string `json:"device_keys"`
		Timeout uint64              `json:"timeout"`
	}{map[string][]string{user: {}}, 3000}
	task, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	raw, e := a.requestIfCurrent(task, http.MethodPost, a.endpoint("_matrix", "client", "v3", "keys", "query"),
		req, true, 64<<10, "MatrixRTC empty ghost key check", current)
	defer clear(raw)
	// No device ID is admissible before the first device is issued.
	if e != nil || task.Err() != nil || !current() || validateNoInitialSigningRoots(raw, user, "") != nil {
		return ErrInitialKeyState
	}
	return nil
}
