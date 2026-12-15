//go:build livekit_pinned

package sfuroom

import (
	"context"
	"errors"
	"net"
	"net/http"
	"syscall"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/livekit/server-sdk-go/v2/signalling"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
)

var errRetryableJoin = errors.New("temporary LiveKit transport failure")

func retryableJoinError(err error) bool {
	var status *signalling.PinnedHandshakeFailure
	if errors.As(err, &status) {
		return status.TemporaryHTTPFailure()
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, lksdk.ErrConnectionTimeout) {
		return true
	}
	for _, transient := range []error{syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.ENETUNREACH, syscall.EHOSTUNREACH} {
		if errors.Is(err, transient) {
			return true
		}
	}
	var network net.Error
	return errors.As(err, &network) && network.Timeout()
}

func retryablePermitError(err error) bool {
	var status *focus.HTTPFailure
	return errors.As(err, &status) && status.MatrixCode == "" &&
		(status.Status == http.StatusBadGateway || status.Status == http.StatusServiceUnavailable || status.Status == http.StatusGatewayTimeout)
}

type issueReplacementPermit func(context.Context) (focus.JoinPermit, *focus.TokenLease, error)

// RetryReplacement owns one bounded install operation on a fully retired
// transport. Every transient attempt uses a fresh same-owner permit and SDK
// room. It does not send keys, publish tracks, or retry an ambiguous commit.
func (r *Room) RetryReplacement(task context.Context, issue issueReplacementPermit, matrixCurrent func() bool) (*Room, *focus.TokenLease, error) {
	return r.retryReplacement(task, issue, matrixCurrent, pinnedConnection, waitReplacement)
}

// RetryMembershipBoundReplacement is for an already-owned controller whose
// same physical connection must survive later verified group epochs. The
// exact epoch still gates dialing and completion. The unpublished room then
// keeps only its original owned Matrix membership lifetime; each media/key
// operation requires its own current epoch proof.
func (r *Room) RetryMembershipBoundReplacement(task context.Context, issue issueReplacementPermit, epochCurrent func() bool) (*Room, *focus.TokenLease, error) {
	return r.retryBoundReplacement(task, issue, epochCurrent, pinnedConnection, waitReplacement, true)
}

func waitReplacement(task context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-task.Done():
		return false
	case <-timer.C:
		return task.Err() == nil
	}
}

func (r *Room) retryReplacement(task context.Context, issue issueReplacementPermit, matrixCurrent func() bool, factory connectionFactory, wait func(context.Context, time.Duration) bool) (*Room, *focus.TokenLease, error) {
	return r.retryBoundReplacement(task, issue, matrixCurrent, factory, wait, false)
}

func (r *Room) retryBoundReplacement(task context.Context, issue issueReplacementPermit, matrixCurrent func() bool, factory connectionFactory, wait func(context.Context, time.Duration) bool, membershipBound bool) (*Room, *focus.TokenLease, error) {
	if task == nil || issue == nil || matrixCurrent == nil || factory == nil || wait == nil {
		return nil, nil, ErrRoomBinding
	}
	deadline, bounded := task.Deadline()
	current := func() bool {
		return bounded && time.Now().Before(deadline) && task.Err() == nil && r.RecoveryEligible() && matrixCurrent()
	}
	if !current() || !r.recoveryStarted.CompareAndSwap(false, true) {
		return nil, nil, ErrRoomBinding
	}
	run, stop := context.WithCancel(task)
	stopLife := context.AfterFunc(r.parent, stop)
	defer func() { stopLife(); stop() }()
	if !r.WaitForRetiredTransport(run) {
		return nil, nil, ErrRoomBinding
	}
	for delay := 250 * time.Millisecond; current(); delay = min(delay*2, 4*time.Second) {
		attempt, end := context.WithTimeout(run, roomJoinBudget)
		permit, lease, err := issue(attempt)
		if err != nil {
			end()
			if lease != nil {
				lease.Close()
			}
			if !retryablePermitError(err) || !current() || !wait(run, delay) {
				return nil, nil, err
			}
			continue
		}
		if !current() || lease == nil || !permit.Replaces(r.permit) || attempt.Err() != nil {
			end()
			if lease != nil {
				lease.Close()
			}
			return nil, nil, ErrRoomBinding
		}
		candidate, err := r.connectReplacement(attempt, permit, matrixCurrent, factory, membershipBound)
		finishedInTime := attempt.Err() == nil
		end()
		if err == nil {
			if finishedInTime && current() && candidate.Usable() {
				return candidate, lease, nil
			}
			candidate.Close()
			lease.Close()
			return nil, nil, ErrRoomBinding
		}
		lease.Close()
		if !errors.Is(err, errRetryableJoin) || !current() || !wait(run, delay) {
			return nil, nil, err
		}
	}
	return nil, nil, ErrRoomBinding
}
