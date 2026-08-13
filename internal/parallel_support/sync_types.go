package parallel_support

// The payloads for the cross-process synchronization endpoints.
//
// Fields are flat, exported scalars so they round-trip identically through the HTTP server's JSON
// codec and the RPC server's gob codec.  Avoid embedded structs: JSON flattens anonymous fields
// while gob does not.
//
// Misuse (double-unlock, forged token, ...) is reported in the Error field rather than as a
// returned error.  The HTTP status protocol can only carry ErrorEarly, ErrorGone and ErrorFailed;
// anything else collapses to a bare 500 that the client renders as "received unexpected status
// code 500", which would give HTTP and RPC users different diagnostics for the same mistake.

type MutexLockRequest struct {
	Name string
	Proc int
}

type MutexLockResponse struct {
	Error string
	Token uint64
	// ReclaimedFrom is the process that held the mutex and exited without unlocking it.  Zero when
	// the mutex was acquired normally.
	ReclaimedFrom int
}

type MutexUnlockRequest struct {
	Name string
	// Token alone identifies the grant being released, so the releasing process does not need to
	// name itself.
	Token uint64
}

type MutexUnlockResponse struct {
	Error string
}
