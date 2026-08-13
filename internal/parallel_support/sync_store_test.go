package parallel_support_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/onsi/ginkgo/v2/internal/parallel_support"
)

var _ = Describe("SyncStore", func() {
	var store *parallel_support.SyncStore
	var alive []bool

	// alive is 1-indexed to match Ginkgo's process numbering; index 0 is unused.
	allAlive := func() []bool { return []bool{false, true, true, true} }

	lock := func(proc int) (parallel_support.MutexLockResponse, error) {
		return store.MutexLock(parallel_support.MutexLockRequest{Name: "the-lock", Proc: proc}, alive)
	}

	unlock := func(token uint64) parallel_support.MutexUnlockResponse {
		return store.MutexUnlock(parallel_support.MutexUnlockRequest{Name: "the-lock", Token: token})
	}

	BeforeEach(func() {
		store = parallel_support.NewSyncStore()
		alive = allAlive()
	})

	Describe("granting the mutex", func() {
		It("grants an unheld mutex and issues a token", func() {
			resp, err := lock(1)
			Ω(err).ShouldNot(HaveOccurred())
			Ω(resp.Error).Should(BeEmpty())
			Ω(resp.Token).ShouldNot(BeZero())
			Ω(resp.ReclaimedFrom).Should(BeZero())
		})

		It("makes other processes wait while it is held", func() {
			Ω(lock(1)).Error().ShouldNot(HaveOccurred())

			_, err := lock(2)
			Ω(err).Should(MatchError(parallel_support.ErrorEarly))
		})

		It("makes the holding process wait too - the mutex is not reentrant", func() {
			Ω(lock(1)).Error().ShouldNot(HaveOccurred())

			_, err := lock(1)
			Ω(err).Should(MatchError(parallel_support.ErrorEarly))
		})

		It("grants the mutex to a waiter once it is unlocked", func() {
			first, _ := lock(1)
			Ω(unlock(first.Token).Error).Should(BeEmpty())

			second, err := lock(2)
			Ω(err).ShouldNot(HaveOccurred())
			Ω(second.Token).ShouldNot(Equal(first.Token))
		})

		It("keeps mutexes with different names independent", func() {
			Ω(lock(1)).Error().ShouldNot(HaveOccurred())

			resp, err := store.MutexLock(parallel_support.MutexLockRequest{Name: "other-lock", Proc: 2}, alive)
			Ω(err).ShouldNot(HaveOccurred())
			Ω(resp.Error).Should(BeEmpty())
		})

	})

	Describe("reclaiming the mutex from a process that exited while holding it", func() {
		var firstToken uint64

		BeforeEach(func() {
			resp, err := lock(2)
			Ω(err).ShouldNot(HaveOccurred())
			firstToken = resp.Token
			alive[2] = false
		})

		It("grants the mutex to the next process and reports who it was reclaimed from", func() {
			resp, err := lock(1)
			Ω(err).ShouldNot(HaveOccurred())
			Ω(resp.ReclaimedFrom).Should(Equal(2))
		})

		It("reports the reclaim only once", func() {
			second, _ := lock(1)
			Ω(unlock(second.Token).Error).Should(BeEmpty())

			third, err := lock(3)
			Ω(err).ShouldNot(HaveOccurred())
			Ω(third.ReclaimedFrom).Should(BeZero())
		})

		It("invalidates the dead process' token so it cannot release the new holder's lock", func() {
			second, _ := lock(1)

			Ω(unlock(firstToken).Error).ShouldNot(BeEmpty())

			// process 1 still holds it, so process 3 must still wait
			_, err := lock(3)
			Ω(err).Should(MatchError(parallel_support.ErrorEarly))

			Ω(unlock(second.Token).Error).Should(BeEmpty())
		})

		It("does not reclaim from a process it knows nothing about", func() {
			store = parallel_support.NewSyncStore()
			Ω(lock(2)).Error().ShouldNot(HaveOccurred())

			// an empty liveness snapshot means the suite is running without the CLI
			alive = []bool{}
			_, err := lock(1)
			Ω(err).Should(MatchError(parallel_support.ErrorEarly))
		})
	})

	Describe("releasing the mutex", func() {
		It("errors when the mutex was never locked", func() {
			Ω(unlock(1).Error).Should(ContainSubstring("is not currently locked"))
		})

		It("errors on a double unlock", func() {
			resp, _ := lock(1)
			Ω(unlock(resp.Token).Error).Should(BeEmpty())

			Ω(unlock(resp.Token).Error).Should(ContainSubstring("is not currently locked"))
		})

		It("errors on a forged token and leaves the lock held", func() {
			resp, _ := lock(1)

			Ω(unlock(resp.Token + 1000).Error).Should(ContainSubstring("was not locked by this handle"))

			_, err := lock(3)
			Ω(err).Should(MatchError(parallel_support.ErrorEarly))
		})

		It("errors when a stale handle unlocks after the mutex was re-granted", func() {
			first, _ := lock(1)
			Ω(unlock(first.Token).Error).Should(BeEmpty())
			second, _ := lock(2)

			Ω(unlock(first.Token).Error).ShouldNot(BeEmpty())

			// process 2 still holds it
			_, err := lock(3)
			Ω(err).Should(MatchError(parallel_support.ErrorEarly))
			Ω(unlock(second.Token).Error).Should(BeEmpty())
		})
	})
})
