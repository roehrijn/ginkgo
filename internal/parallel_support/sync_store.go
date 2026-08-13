package parallel_support

import (
	"fmt"
	"sync"
)

// SyncStore holds the state behind Ginkgo's cross-process synchronization primitives.
//
// It is driven by the parallel-support server when specs run in parallel, and directly in-process
// when they don't, so that both modes share one implementation of the rules and one set of
// diagnostics.
//
// The liveness of each process is passed in as a snapshot rather than queried, because the server
// reads it under a different lock.  alive is 1-indexed to match Ginkgo's process numbering; index 0
// is unused.
type SyncStore struct {
	lock      sync.Mutex
	mutexes   map[string]*mutexRecord
	nextToken uint64
}

type mutexRecord struct {
	// heldBy is the process currently holding the mutex, or 0 when it is free.
	heldBy int
	// token identifies the current grant.  Unlock requires an exact match, so a grant that has been
	// superseded - by a normal unlock or by reclaiming the mutex from a process that died holding
	// it - can never release somebody else's lock.
	token uint64
	// reclaimedFrom carries the identity of a dead holder forward to the next process that acquires
	// the mutex, which then reports it.
	reclaimedFrom int
}

func NewSyncStore() *SyncStore {
	return &SyncStore{
		mutexes: map[string]*mutexRecord{},
	}
}

// MutexLock returns ErrorEarly while the mutex is held by a live process, which is the caller's cue
// to poll.  A mutex held by a process that has since exited is reclaimed rather than waited on.
func (s *SyncStore) MutexLock(req MutexLockRequest, alive []bool) (MutexLockResponse, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	m := s.mutexes[req.Name]
	if m == nil {
		m = &mutexRecord{}
		s.mutexes[req.Name] = m
	}

	if m.heldBy != 0 && !procIsAliveIn(alive, m.heldBy) {
		m.reclaimedFrom = m.heldBy
		m.heldBy, m.token = 0, 0
	}

	if m.heldBy != 0 {
		return MutexLockResponse{}, ErrorEarly
	}

	s.nextToken++
	m.heldBy, m.token = req.Proc, s.nextToken
	reclaimedFrom := m.reclaimedFrom
	m.reclaimedFrom = 0

	return MutexLockResponse{Token: m.token, ReclaimedFrom: reclaimedFrom}, nil
}

func (s *SyncStore) MutexUnlock(req MutexUnlockRequest) MutexUnlockResponse {
	s.lock.Lock()
	defer s.lock.Unlock()

	m := s.mutexes[req.Name]
	if m == nil || m.heldBy == 0 {
		return MutexUnlockResponse{Error: fmt.Sprintf("GinkgoMutex %q is not currently locked", req.Name)}
	}
	if m.token != req.Token {
		return MutexUnlockResponse{Error: fmt.Sprintf("GinkgoMutex %q was not locked by this handle - it is currently held by process %d", req.Name, m.heldBy)}
	}

	m.heldBy, m.token = 0, 0

	return MutexUnlockResponse{}
}

// procIsAliveIn mirrors ServerHandler.procIsAlive: a process Ginkgo knows nothing about is assumed
// to be alive.  The bounds check matters because the process index arrives over the wire.
func procIsAliveIn(alive []bool, proc int) bool {
	if proc < 0 || proc >= len(alive) {
		return true
	}
	return alive[proc]
}
