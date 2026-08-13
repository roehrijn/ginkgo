package ginkgo

import (
	"context"
	"fmt"
	"sync"

	"github.com/onsi/ginkgo/v2/internal/global"
	"github.com/onsi/ginkgo/v2/types"
)

/*
GinkgoMutex returns a named mutual-exclusion lock that is shared by every parallel process running
the suite.  Use it to serialize access to a resource that cannot be sharded across processes.

**This is an experimental feature and the public-facing interface may change in a future minor version of Ginkgo**

Processes find each other by name, so every caller passing the same name gets the same lock.  You
typically construct one once and reuse it:

	var configLock = GinkgoMutex("global-config")

	It("runs in strict mode", func(ctx SpecContext) {
		Expect(configLock.Lock(ctx)).To(Succeed())
		defer configLock.Unlock()

		// no other spec, on any process, is in this section right now
	}, SpecTimeout(time.Minute))

The mutex is not reentrant, provides no fairness guarantee, and does not unlock itself when a node
ends - pair every Lock with a defer or a DeferCleanup.  When the suite is not running in parallel
the mutex is process-local, so specs behave the same way under ginkgo and ginkgo -p.

You can learn more about GinkgoMutex here: https://onsi.github.io/ginkgo/#serializing-access-to-a-shared-resource-with-ginkgomutex
*/
func GinkgoMutex(name string) *GinkgoMutexHandle {
	handle := &GinkgoMutexHandle{name: name}
	if name == "" {
		handle.err = fmt.Errorf("GinkgoMutex requires a non-empty name")
	}
	return handle
}

/*
GinkgoMutexHandle is a handle to a named cross-process lock.  Construct one with GinkgoMutex.

A handle is safe to share between goroutines, but it represents a single lock: whichever goroutine
calls Unlock releases the lock the handle holds, regardless of which one acquired it.
*/
type GinkgoMutexHandle struct {
	name string
	err  error

	lock sync.Mutex
	// token identifies this handle's current grant.  Zero means the handle does not hold the lock.
	token uint64
}

/*
Lock acquires the mutex, blocking until it is available.

Lock polls until the mutex is free, so it must be given a context that will eventually be cancelled
if you want a deadlock to surface as a failure rather than a hang.  Passing an interruptible node's
SpecContext, together with SpecTimeout or NodeTimeout, is the recommended approach.  Lock also
returns if the suite begins aborting.

The returned error is non-nil if the context was cancelled, if the suite is aborting, or if Lock was
called outside of a running spec.

You can learn more about GinkgoMutex here: https://onsi.github.io/ginkgo/#serializing-access-to-a-shared-resource-with-ginkgomutex
*/
func (m *GinkgoMutexHandle) Lock(ctx context.Context) error {
	GinkgoHelper()
	if m.err != nil {
		return m.err
	}

	primitives, err := global.Suite.SyncPrimitives(m.describe(), types.NewCodeLocation(1))
	if err != nil {
		return err
	}

	detach := AttachProgressReporter(func() string {
		return fmt.Sprintf("waiting to acquire %s", m.describe())
	})
	defer detach()

	token, reclaimedFrom, err := primitives.MutexLock(ctx, m.name)
	if err != nil {
		return err
	}

	m.lock.Lock()
	m.token = token
	m.lock.Unlock()

	if reclaimedFrom != 0 {
		fmt.Fprintf(GinkgoWriter, "%s was reclaimed from process %d, which exited while holding it.  Whatever it was guarding may be in an unknown state.\n", m.describe(), reclaimedFrom)
	}

	return nil
}

/*
Unlock releases the mutex.

It returns an error if this handle does not currently hold the lock - because it was never acquired,
because it was already released, or because the lock was reclaimed after this process was seen to
exit.

You can learn more about GinkgoMutex here: https://onsi.github.io/ginkgo/#serializing-access-to-a-shared-resource-with-ginkgomutex
*/
func (m *GinkgoMutexHandle) Unlock() error {
	GinkgoHelper()
	if m.err != nil {
		return m.err
	}

	primitives, err := global.Suite.SyncPrimitives(m.describe(), types.NewCodeLocation(1))
	if err != nil {
		return err
	}

	// Clear the token before the round trip so that a second Unlock fails here rather than racing
	// to release a grant this handle no longer owns.
	m.lock.Lock()
	token := m.token
	m.token = 0
	m.lock.Unlock()

	if token == 0 {
		return fmt.Errorf("%s is not held by this handle", m.describe())
	}

	return primitives.MutexUnlock(m.name, token)
}

func (m *GinkgoMutexHandle) describe() string {
	return fmt.Sprintf("GinkgoMutex %q", m.name)
}
