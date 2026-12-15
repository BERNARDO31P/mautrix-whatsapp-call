package workeripc

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/voipbridge/rtcwire"
)

const groupInviteBudget = 5 * time.Second
const groupInviteCapacity = 8

var errGroupInviteAuthority = errors.New("group invitation caller or membership is no longer verified")

// Each job binds the exact admitted group generation at receipt. A fresh
// device lookup must complete before the same generation can authorize a
// write; it cannot turn a stale request into an invitation in a later group.
type groupInviteRequest struct {
	targets []string
	current func() bool
	expires time.Time
}

func runGroupInvites(ctx context.Context, peer *rtcwire.Peer, call string, jobs <-chan groupInviteRequest, slots chan struct{},
	lookup func(context.Context, func() bool) error, owned func() bool) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case job := <-jobs:
			err := func() error {
				defer func() { <-slots }()
				task, stop := context.WithDeadline(ctx, job.expires)
				current := func() bool { return task.Err() == nil && owned() && job.current() }
				if !current() {
					stop()
					return nil
				}
				if e := lookup(task, current); e != nil {
					valid := current()
					stop()
					if !valid {
						return nil
					}
					return errors.Join(errGroupInviteAuthority, e)
				}
				_, e := peer.SendContextIfCurrent(task, rtcwire.Message{Type: "matrix_group_invite", CallID: call, Targets: job.targets}, current)
				stop()
				if e != nil {
					// A partial wire frame cannot be treated as an expired job.
					return e
				}
				return nil
			}()
			if err != nil {
				return err
			}
		}
	}
}
