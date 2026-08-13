package internal

import (
	"context"
	"errors"
	"time"

	"github.com/onsi/ginkgo/v2/internal/parallel_support"
	"github.com/onsi/ginkgo/v2/types"
)

// SyncPrimitives backs Ginkgo's cross-process synchronization DSL.
//
// The blocking is implemented here rather than in the parallel-support clients because it needs a
// context: those clients make one attempt and report ErrorEarly, and this layer decides how long to
// keep asking.  Keeping the loop here also means it is written once for both the HTTP and the RPC
// transport, and once more for the in-process case, so the three cannot drift.
type SyncPrimitives interface {
	MutexLock(ctx context.Context, name string) (token uint64, reclaimedFrom int, err error)
	MutexUnlock(name string, token uint64) error
}

// LOCAL_POLLING_INTERVAL is used when specs run in a single process, where contention is between
// goroutines and a network round trip is not in the way.
var LOCAL_POLLING_INTERVAL = time.Millisecond

func NewClientSyncPrimitives(client parallel_support.Client, proc int) SyncPrimitives {
	return &clientSyncPrimitives{client: client, proc: proc}
}

func NewLocalSyncPrimitives() SyncPrimitives {
	return &localSyncPrimitives{store: parallel_support.NewSyncStore()}
}

type clientSyncPrimitives struct {
	client parallel_support.Client
	proc   int
}

func (s *clientSyncPrimitives) MutexLock(ctx context.Context, name string) (uint64, int, error) {
	return pollForMutex(ctx, name, parallel_support.POLLING_INTERVAL, s.client.ShouldAbort, func() (parallel_support.MutexLockResponse, error) {
		return s.client.TryMutexLock(name, s.proc)
	})
}

func (s *clientSyncPrimitives) MutexUnlock(name string, token uint64) error {
	return unlockError(s.client.MutexUnlock(name, token))
}

// localSyncPrimitives drives the same store the server does, so a suite running in a single process
// enforces the same rules and produces the same messages as one running in parallel.
type localSyncPrimitives struct {
	store *parallel_support.SyncStore
}

// aliveInSerial reports the only process there is as alive, which keeps the store from ever
// reclaiming a mutex.  In a single process there is nobody left to hand it to.
var aliveInSerial = []bool{false, true}

func (s *localSyncPrimitives) MutexLock(ctx context.Context, name string) (uint64, int, error) {
	return pollForMutex(ctx, name, LOCAL_POLLING_INTERVAL, nil, func() (parallel_support.MutexLockResponse, error) {
		return s.store.MutexLock(parallel_support.MutexLockRequest{Name: name, Proc: 1}, aliveInSerial)
	})
}

func (s *localSyncPrimitives) MutexUnlock(name string, token uint64) error {
	return unlockError(s.store.MutexUnlock(parallel_support.MutexUnlockRequest{Name: name, Token: token}), nil)
}

// pollForMutex retries until the mutex is granted, the context ends, or the suite starts aborting.
// It also unpacks the server's in-band misuse message, so that conversion lives in one place for
// both the parallel and the single-process path.
func pollForMutex(ctx context.Context, name string, interval time.Duration, shouldAbort func() bool, attempt func() (parallel_support.MutexLockResponse, error)) (uint64, int, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}

		resp, err := attempt()
		if err == parallel_support.ErrorEarly {
			if shouldAbort != nil && shouldAbort() {
				return 0, 0, types.GinkgoErrors.SyncPrimitiveAborted(name)
			}
			select {
			case <-ctx.Done():
				return 0, 0, ctx.Err()
			case <-time.After(interval):
			}
			continue
		}
		if err != nil {
			return 0, 0, err
		}
		if resp.Error != "" {
			return 0, 0, errors.New(resp.Error)
		}
		return resp.Token, resp.ReclaimedFrom, nil
	}
}

func unlockError(resp parallel_support.MutexUnlockResponse, err error) error {
	if err != nil {
		return err
	}
	if resp.Error != "" {
		return errors.New(resp.Error)
	}
	return nil
}
