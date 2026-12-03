package tarodomain

import (
	"context"
	"time"
)

// LeaseStore holds named, time-limited leases, so that one worker replica at
// a time runs each background job (§24.4.2): the sequencer, catch-up and the
// saga timeout scheduler. A PostgreSQL or D1 provider keeps them in
// tarodomain_locks, with expires_at in epoch milliseconds.
//
// A lease saves duplicate work; it is not a lock. A holder that stalls past
// its expiry can run alongside the next holder, so every leased job must stay
// correct when two runs overlap.
//
// The rules every store must follow:
//
//   - Time is the provider's clock (ClockOf), cut to milliseconds. A lease
//     acquired or renewed at now with ttl expires at now + ttl, and is held
//     up to and including that instant: it is expired once now is later.
//   - Acquire succeeds on a lease nobody holds, on an expired one, and for
//     the holder that already holds it, where it extends the lease to now +
//     ttl. While another holder's lease is unexpired it returns false.
//   - Renew extends the lease to now + ttl and returns true while the lease
//     still names the holder, even if it has expired and nobody took it. It
//     returns false once another holder has acquired the lease, or after the
//     lease was released: the holder has lost it and must stop the job.
//   - Release by the holder frees the lease at once. Release by anyone else,
//     or of a lease nobody holds, changes nothing.
//   - An empty name or holder, or a ttl that isn't positive, is
//     INVALID_CONFIGURATION.
//
// Each check and its write are atomic: of two holders racing to acquire a
// free lease, exactly one gets it.
type LeaseStore interface {
	// Acquire takes the lease for holder until now + ttl, and reports whether
	// it did.
	Acquire(ctx context.Context, name, holder string, ttl time.Duration) (bool, error)
	// Renew extends holder's lease until now + ttl, and reports false if the
	// lease was lost.
	Renew(ctx context.Context, name, holder string, ttl time.Duration) (bool, error)
	// Release frees the lease if holder holds it.
	Release(ctx context.Context, name, holder string) error
}

// LeaseProvider is implemented by providers that offer leases. A provider
// without it can't run the worker (§24.4.2); the lease contract suite skips
// it.
type LeaseProvider interface {
	// CreateLeaseStore returns the provider's lease store.
	CreateLeaseStore() (LeaseStore, error)
}
