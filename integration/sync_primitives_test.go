package integration_test

import (
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
)

func startGinkgoWithExtraEnv(dir string, env []string, args ...string) *gexec.Session {
	cmd := ginkgoCommand(dir, args...)
	cmd.Env = append(os.Environ(), env...)
	session, err := gexec.Start(cmd, GinkgoWriter, GinkgoWriter)
	Ω(err).ShouldNot(HaveOccurred())
	return session
}

var _ = Describe("GinkgoMutex", func() {
	// Only the default protocol is exercised here.  Both codecs already round-trip the mutex
	// payloads in the parallel_support suite, which runs its mutex specs against a real HTTP server
	// and a real RPC server; repeating that at this tier costs a full 3-process run for no new
	// coverage.
	It("serializes access to the mutex across parallel processes", func() {
		fm.MountFixture("sync_primitives")

		sharedDir := GinkgoT().TempDir()
		env := []string{"SYNC_FIXTURE_DIR=" + sharedDir}

		session := startGinkgoWithExtraEnv(fm.PathTo("sync_primitives"), env, "--no-color", "--procs=3")
		Eventually(session).Should(gexec.Exit(0))

		contents, err := os.ReadFile(filepath.Join(sharedDir, "access.log"))
		Ω(err).ShouldNot(HaveOccurred())

		lines := strings.Split(strings.TrimSpace(string(contents)), "\n")
		Ω(lines).Should(HaveLen(18), "each of the 9 specs should log an ENTER and an EXIT")

		// If the mutex holds, every ENTER is immediately followed by the matching EXIT.
		// Interleaving from two processes would break the pairing.
		for i := 0; i < len(lines); i += 2 {
			enter, exit := lines[i], lines[i+1]
			Ω(enter).Should(HavePrefix("ENTER "), "expected an ENTER at line %d, got %q", i, enter)
			Ω(exit).Should(Equal("EXIT " + strings.TrimPrefix(enter, "ENTER ")))
		}
	})

	It("reclaims the mutex when the process holding it exits, instead of hanging", func() {
		fm.MountFixture("sync_primitives_crash")

		sharedDir := GinkgoT().TempDir()
		env := []string{"SYNC_FIXTURE_DIR=" + sharedDir}

		session := startGinkgoWithExtraEnv(fm.PathTo("sync_primitives_crash"), env, "--no-color", "--procs=3")
		Eventually(session).Should(gexec.Exit(1))
		output := string(session.Out.Contents()) + string(session.Err.Contents())

		// Proves the lock really was held at the moment the process died, so the assertion below
		// is about reclaiming it rather than about an uncontended lock.
		Ω(filepath.Join(sharedDir, "locked")).Should(BeAnExistingFile())

		// The surviving processes must get the lock rather than block on a dead holder.
		Ω(strings.Count(output, "ACQUIRED_AFTER_CRASH")).Should(Equal(4))

		// A process that exits without reporting back is what Ginkgo calls out here; the point of
		// this spec is that the run ends rather than hanging on the abandoned lock.
		Ω(output).Should(ContainSubstring("Ginkgo timed out waiting for all parallel procs to report back"))
	})
})
