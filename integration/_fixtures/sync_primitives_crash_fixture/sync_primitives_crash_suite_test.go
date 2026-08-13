package sync_primitives_crash_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestSyncPrimitivesCrash(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Sync Primitives Crash Suite")
}

var sharedResource = GinkgoMutex("shared-resource")

// One spec takes the lock and kills its process without releasing it.  The others must still be
// able to acquire it, so the suite has to terminate rather than hang.
var _ = Describe("a process that exits while holding the mutex", func() {
	It("grabs the lock and dies", func(ctx SpecContext) {
		Expect(sharedResource.Lock(ctx)).To(Succeed())
		// Written to a file rather than logged: this process is about to die, and Ginkgo's output
		// interceptor never gets the chance to forward its captured output.
		Expect(os.WriteFile(filepath.Join(os.Getenv("SYNC_FIXTURE_DIR"), "locked"), []byte("locked"), 0666)).To(Succeed())
		os.Exit(1)
	}, SpecTimeout(time.Minute))

	for i := 0; i < 4; i++ {
		It("still gets the lock", func(ctx SpecContext) {
			Expect(sharedResource.Lock(ctx)).To(Succeed())
			defer func() {
				Expect(sharedResource.Unlock()).To(Succeed())
			}()
			fmt.Println("ACQUIRED_AFTER_CRASH")
		}, SpecTimeout(time.Minute))
	}
})
