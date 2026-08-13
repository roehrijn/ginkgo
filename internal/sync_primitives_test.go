package internal_test

import (
	"context"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/onsi/ginkgo/v2/internal"
	"github.com/onsi/ginkgo/v2/internal/parallel_support"
	. "github.com/onsi/ginkgo/v2/internal/test_helpers"
)

var _ = Describe("SyncPrimitives", func() {
	Describe("the local primitives used when the suite runs in a single process", func() {
		var primitives internal.SyncPrimitives

		BeforeEach(func() {
			primitives = internal.NewLocalSyncPrimitives()
		})

		It("grants an unheld mutex", func() {
			token, reclaimedFrom, err := primitives.MutexLock(context.Background(), "a-mutex")
			Ω(err).ShouldNot(HaveOccurred())
			Ω(token).ShouldNot(BeZero())
			Ω(reclaimedFrom).Should(BeZero())
		})

		It("errors when unlocking a mutex it does not hold", func() {
			Ω(primitives.MutexUnlock("a-mutex", 1)).ShouldNot(Succeed())
		})

		It("serializes goroutines contending for the same mutex", func() {
			const goroutines = 4
			var wg sync.WaitGroup
			var lock sync.Mutex
			concurrent, maxConcurrent := 0, 0

			wg.Add(goroutines)
			for i := 0; i < goroutines; i++ {
				go func() {
					defer GinkgoRecover()
					defer wg.Done()

					token, _, err := primitives.MutexLock(context.Background(), "a-mutex")
					Ω(err).ShouldNot(HaveOccurred())

					lock.Lock()
					concurrent += 1
					if concurrent > maxConcurrent {
						maxConcurrent = concurrent
					}
					lock.Unlock()

					time.Sleep(5 * time.Millisecond)

					lock.Lock()
					concurrent -= 1
					lock.Unlock()

					Ω(primitives.MutexUnlock("a-mutex", token)).Should(Succeed())
				}()
			}
			wg.Wait()

			Ω(maxConcurrent).Should(Equal(1), "only one goroutine should hold the mutex at a time")
		})

		It("returns when the context is cancelled rather than deadlocking", func() {
			_, _, err := primitives.MutexLock(context.Background(), "a-mutex")
			Ω(err).ShouldNot(HaveOccurred())

			// the mutex is not reentrant, so this can only end when the context does
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			done := make(chan error)
			go func() {
				defer GinkgoRecover()
				_, _, err := primitives.MutexLock(ctx, "a-mutex")
				done <- err
			}()

			Eventually(done).Should(Receive(MatchError(context.DeadlineExceeded)))
		})

		It("returns immediately when handed an already-cancelled context", func() {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			_, _, err := primitives.MutexLock(ctx, "a-mutex")
			Ω(err).Should(MatchError(context.Canceled))
		})
	})

	Describe("the client-backed primitives used when the suite runs in parallel", func() {
		var primitives []internal.SyncPrimitives
		var exitChannels map[int]chan any

		BeforeEach(func() {
			var client parallel_support.Client
			_, client, exitChannels = SetUpServerAndClient(3)

			primitives = nil
			for proc := 1; proc <= 3; proc++ {
				primitives = append(primitives, internal.NewClientSyncPrimitives(client, proc))
			}
		})

		// primitives is 0-indexed while Ginkgo processes are 1-indexed
		forProc := func(proc int) internal.SyncPrimitives { return primitives[proc-1] }

		It("only lets one process hold the mutex at a time", func() {
			token, _, err := forProc(1).MutexLock(context.Background(), "a-mutex")
			Ω(err).ShouldNot(HaveOccurred())

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, _, err = forProc(2).MutexLock(ctx, "a-mutex")
			Ω(err).Should(MatchError(context.DeadlineExceeded))

			Ω(forProc(1).MutexUnlock("a-mutex", token)).Should(Succeed())

			_, _, err = forProc(2).MutexLock(context.Background(), "a-mutex")
			Ω(err).ShouldNot(HaveOccurred())
		})

		It("hands a waiting process the mutex as soon as it is released", func() {
			token, _, err := forProc(1).MutexLock(context.Background(), "a-mutex")
			Ω(err).ShouldNot(HaveOccurred())

			acquired := make(chan uint64)
			go func() {
				defer GinkgoRecover()
				token, _, err := forProc(2).MutexLock(context.Background(), "a-mutex")
				Ω(err).ShouldNot(HaveOccurred())
				acquired <- token
			}()

			Consistently(acquired, 100*time.Millisecond).ShouldNot(Receive())
			Ω(forProc(1).MutexUnlock("a-mutex", token)).Should(Succeed())
			Eventually(acquired).Should(Receive())
		})

		It("reclaims the mutex when the process holding it exits", func() {
			_, _, err := forProc(2).MutexLock(context.Background(), "a-mutex")
			Ω(err).ShouldNot(HaveOccurred())

			acquired := make(chan int)
			go func() {
				defer GinkgoRecover()
				_, reclaimedFrom, err := forProc(1).MutexLock(context.Background(), "a-mutex")
				Ω(err).ShouldNot(HaveOccurred())
				acquired <- reclaimedFrom
			}()

			Consistently(acquired, 100*time.Millisecond).ShouldNot(Receive())
			close(exitChannels[2])
			Eventually(acquired).Should(Receive(Equal(2)))
		})
	})
})
