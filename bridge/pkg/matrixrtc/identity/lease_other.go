//go:build !linux

package identity

import "errors"

var ErrBusy = errors.New("MatrixRTC device is owned by another worker or provisioner")
var ErrInvalidIdentity = errors.New("MatrixRTC identity ownership requires the Linux worker environment")

type Lease struct{}

func Acquire(string) (*Lease, error) { return nil, ErrInvalidIdentity }
func (*Lease) Live() bool            { return false }
func (*Lease) Close() error          { return nil }
