package sync_primitives_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestSyncPrimitives(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Sync Primitives Suite")
}

var sharedResource = GinkgoMutex("shared-resource")

// logPath is deliberately outside the per-process working directory so that every parallel process
// appends to the same file.
func logPath() string {
	return filepath.Join(os.Getenv("SYNC_FIXTURE_DIR"), "access.log")
}

func appendToLog(line string) {
	f, err := os.OpenFile(logPath(), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0666)
	Expect(err).NotTo(HaveOccurred())
	defer f.Close()
	_, err = fmt.Fprintln(f, line)
	Expect(err).NotTo(HaveOccurred())
}

// Each spec brackets its critical section with an enter and an exit line.  If the mutex works, the
// lines pair up perfectly; if two processes overlap, an enter appears between another spec's enter
// and exit.
var _ = Describe("serializing access across processes", func() {
	for i := 0; i < 9; i++ {
		It(fmt.Sprintf("takes its turn %d", i), func(ctx SpecContext) {
			Expect(sharedResource.Lock(ctx)).To(Succeed())
			defer func() {
				Expect(sharedResource.Unlock()).To(Succeed())
			}()

			id := fmt.Sprintf("proc-%d-spec-%d", GinkgoParallelProcess(), i)
			appendToLog("ENTER " + id)
			time.Sleep(20 * time.Millisecond)
			appendToLog("EXIT " + id)
		}, SpecTimeout(time.Minute))
	}
})
