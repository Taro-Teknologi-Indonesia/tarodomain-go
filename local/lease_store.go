package local

import (
	"context"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

const leasesTable = "leases"

// lease is one row of the leases table, keyed by the lease's name.
type lease struct {
	holder    string
	expiresAt time.Time
}

// LeaseStore is the in-memory [tarodomain.LeaseStore], timed by the
// database's clock.
type LeaseStore struct{ db *Database }

// NewLeaseStore returns a lease store over db.
func NewLeaseStore(db *Database) *LeaseStore { return &LeaseStore{db: db} }

var _ tarodomain.LeaseStore = (*LeaseStore)(nil)

// checkLease rejects an empty name or holder, and a ttl that isn't positive.
func checkLease(name, holder string, ttl time.Duration, needTTL bool) error {
	switch {
	case name == "":
		return tarodomain.NewError(tarodomain.CodeInvalidConfiguration, "a lease needs a name")
	case holder == "":
		return tarodomain.NewError(tarodomain.CodeInvalidConfiguration, "a lease needs a holder").
			WithContext("lease", name)
	case needTTL && ttl <= 0:
		return tarodomain.NewError(tarodomain.CodeInvalidConfiguration, "a lease's ttl must be positive").
			WithContext("lease", name).WithContext("ttl", ttl.String())
	}
	return nil
}

// Acquire implements [tarodomain.LeaseStore].
func (s *LeaseStore) Acquire(ctx context.Context, name, holder string, ttl time.Duration) (bool, error) {
	if err := checkLease(name, holder, ttl, true); err != nil {
		return false, err
	}
	acquired := false
	err := s.db.write(ctx, func(tb tables) error {
		m := tableOf[lease](tb, leasesTable).m
		now := s.db.Now()
		if l, ok := m[name]; ok && l.holder != holder && !now.After(l.expiresAt) {
			return nil
		}
		m[name] = lease{holder: holder, expiresAt: tarodomain.NormalizeTime(now.Add(ttl))}
		acquired = true
		return nil
	})
	return acquired, err
}

// Renew implements [tarodomain.LeaseStore].
func (s *LeaseStore) Renew(ctx context.Context, name, holder string, ttl time.Duration) (bool, error) {
	if err := checkLease(name, holder, ttl, true); err != nil {
		return false, err
	}
	renewed := false
	err := s.db.write(ctx, func(tb tables) error {
		m := tableOf[lease](tb, leasesTable).m
		if l, ok := m[name]; ok && l.holder == holder {
			m[name] = lease{holder: holder, expiresAt: tarodomain.NormalizeTime(s.db.Now().Add(ttl))}
			renewed = true
		}
		return nil
	})
	return renewed, err
}

// Release implements [tarodomain.LeaseStore].
func (s *LeaseStore) Release(ctx context.Context, name, holder string) error {
	if err := checkLease(name, holder, 0, false); err != nil {
		return err
	}
	return s.db.write(ctx, func(tb tables) error {
		m := tableOf[lease](tb, leasesTable).m
		if l, ok := m[name]; ok && l.holder == holder {
			delete(m, name)
		}
		return nil
	})
}
