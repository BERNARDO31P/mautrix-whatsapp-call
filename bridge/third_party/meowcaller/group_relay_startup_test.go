package meowcaller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
)

func TestReconcileInitialGroupAllocation(t *testing.T) {
	t.Run("superseded then committed older then settled", func(t *testing.T) {
		attempts := 0
		err := reconcileInitialGroupAllocation(context.Background(), func() (bool, error) {
			attempts++
			switch attempts {
			case 1:
				return false, fmt.Errorf("before submission: %w", errGroupRelaySnapshotSuperseded)
			case 2:
				return false, nil
			default:
				return true, nil
			}
		})
		if err != nil || attempts != 3 {
			t.Fatalf("reconcile returned %v after %d attempts", err, attempts)
		}
	})
	t.Run("ambiguous submission error is not retried", func(t *testing.T) {
		failure := errors.New("partial submission")
		attempts := 0
		err := reconcileInitialGroupAllocation(context.Background(), func() (bool, error) {
			attempts++
			return false, failure
		})
		if !errors.Is(err, failure) || attempts != 1 {
			t.Fatalf("reconcile returned %v after %d attempts", err, attempts)
		}
	})
	t.Run("bounded roster churn", func(t *testing.T) {
		attempts := 0
		err := reconcileInitialGroupAllocation(context.Background(), func() (bool, error) {
			attempts++
			return false, errGroupRelaySnapshotSuperseded
		})
		if err == nil || attempts != groupRelayStartupMaxAttempts {
			t.Fatalf("reconcile returned %v after %d attempts", err, attempts)
		}
	})
	t.Run("already canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := reconcileInitialGroupAllocation(ctx, func() (bool, error) {
			t.Fatal("attempt executed despite cancellation")
			return true, nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
	})
	t.Run("canceled during successful attempt", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := reconcileInitialGroupAllocation(ctx, func() (bool, error) {
			cancel()
			return true, nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
	})
}

func TestSubmitActiveGroupRelayAllocation(t *testing.T) {
	failure := errors.New("write failed")
	for _, tc := range []struct {
		name      string
		n         int
		err, want error
	}{
		{"complete", 3, nil, nil},
		{"short", 1, nil, io.ErrShortWrite},
		{"partial error", 1, failure, failure},
		{"uncertain complete", 3, failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			err := submitActiveGroupRelayAllocation(func(packet []byte) (int, error) {
				calls++
				if len(packet) != 3 {
					t.Fatal("wrong packet")
				}
				return tc.n, tc.err
			}, []byte{1, 2, 3})
			if calls != 1 {
				t.Fatalf("send attempts = %d", calls)
			}
			if tc.want == nil {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, tc.want) || !errors.Is(err, errGroupRelayActiveSubmission) {
				t.Fatalf("wrong submission classification: %v", err)
			}
		})
	}
}
