package tarotest

import (
	"context"
	"sync"
	"time"

	"github.com/Taro-Teknologi-Indonesia/tarodomain-go"
)

// leaseLong is a TTL no case outlives.
const leaseLong = time.Hour

// leaseClock lets a case outlive a short lease: it advances the provider's
// clock when that is a [tarodomain.ManualClock], and otherwise waits.
type leaseClock struct {
	manual *tarodomain.ManualClock
}

// short returns the TTL of a lease that a case lets expire.
func (c leaseClock) short() time.Duration {
	if c.manual != nil {
		return time.Minute
	}
	return 50 * time.Millisecond
}

// expire moves time past the end of a lease of [leaseClock.short] taken now.
func (c leaseClock) expire() {
	if c.manual != nil {
		c.manual.Advance(c.short() + time.Millisecond)
		return
	}
	time.Sleep(3 * c.short())
}

// LeaseContract checks a provider's [tarodomain.LeaseStore]. A provider
// without [tarodomain.LeaseProvider] skips the suite. The expiry cases advance
// the provider's clock if it is a [tarodomain.ManualClock] (see
// [tarodomain.ClockOf]); otherwise they wait out a short lease.
func LeaseContract(t T, newProvider Factory) {
	t.Helper()
	if _, ok := fresh(context.Background(), t, newProvider).(tarodomain.LeaseProvider); !ok {
		t.Skipf("provider has no lease store")
		return
	}
	each := func(name string, f func(t T, ctx context.Context, s tarodomain.LeaseStore, clock leaseClock)) {
		t.Run(name, func(t T) {
			ctx := context.Background()
			p := fresh(ctx, t, newProvider)
			s, err := p.(tarodomain.LeaseProvider).CreateLeaseStore()
			if err != nil {
				t.Fatalf("CreateLeaseStore: %v", err)
			}
			manual, _ := tarodomain.ClockOf(p).(*tarodomain.ManualClock)
			f(t, ctx, s, leaseClock{manual: manual})
		})
	}
	acquire := func(t T, ctx context.Context, s tarodomain.LeaseStore, name, holder string, ttl time.Duration) bool {
		t.Helper()
		ok, err := s.Acquire(ctx, name, holder, ttl)
		noErr(t, err)
		return ok
	}
	renew := func(t T, ctx context.Context, s tarodomain.LeaseStore, name, holder string, ttl time.Duration) bool {
		t.Helper()
		ok, err := s.Renew(ctx, name, holder, ttl)
		noErr(t, err)
		return ok
	}

	each("leases.acquire-free", func(t T, ctx context.Context, s tarodomain.LeaseStore, _ leaseClock) {
		if !acquire(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("acquiring a free lease failed")
		}
		// Leases are independent by name.
		if !acquire(t, ctx, s, "saga-timeouts", "b", leaseLong) {
			t.Errorf("acquiring a second, free lease failed")
		}
		if !renew(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("the holder could not renew")
		}
	})

	each("leases.acquire-held-refused", func(t T, ctx context.Context, s tarodomain.LeaseStore, clock leaseClock) {
		if !acquire(t, ctx, s, "sequencer", "a", clock.short()) {
			t.Fatalf("acquiring a free lease failed")
		}
		if acquire(t, ctx, s, "sequencer", "b", leaseLong) {
			t.Errorf("another holder acquired a held lease")
		}
		// The holder acquires again, which extends its lease past the first
		// expiry.
		if !acquire(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("the holder could not acquire its own lease")
		}
		clock.expire()
		if acquire(t, ctx, s, "sequencer", "b", leaseLong) {
			t.Errorf("another holder acquired a lease its holder had extended")
		}
		if !renew(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("the holder lost its extended lease")
		}
	})

	each("leases.acquire-expired", func(t T, ctx context.Context, s tarodomain.LeaseStore, clock leaseClock) {
		if !acquire(t, ctx, s, "sequencer", "a", clock.short()) {
			t.Fatalf("acquiring a free lease failed")
		}
		if clock.manual != nil {
			// Held up to and including its expiry.
			clock.manual.Advance(clock.short())
			if acquire(t, ctx, s, "sequencer", "b", leaseLong) {
				t.Errorf("acquired at the instant the lease expires")
			}
		}
		clock.expire()
		if !acquire(t, ctx, s, "sequencer", "b", leaseLong) {
			t.Fatalf("a new holder could not acquire an expired lease")
		}
		if acquire(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("the old holder took the lease back from the new one")
		}
	})

	each("leases.renew-lost", func(t T, ctx context.Context, s tarodomain.LeaseStore, clock leaseClock) {
		if !acquire(t, ctx, s, "sequencer", "a", clock.short()) {
			t.Fatalf("acquiring a free lease failed")
		}
		clock.expire()
		// Expired but untaken, the lease is not lost yet.
		if !renew(t, ctx, s, "sequencer", "a", clock.short()) {
			t.Errorf("renewing an expired lease nobody took failed")
		}
		clock.expire()
		if !acquire(t, ctx, s, "sequencer", "b", leaseLong) {
			t.Fatalf("a new holder could not acquire an expired lease")
		}
		if renew(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("the old holder renewed a lease another holder took")
		}
		if !renew(t, ctx, s, "sequencer", "b", leaseLong) {
			t.Errorf("the new holder could not renew")
		}
		// A renew neither takes nor creates a lease.
		if renew(t, ctx, s, "cron-dispatcher", "a", leaseLong) {
			t.Errorf("renewed a lease nobody holds")
		}
		if !acquire(t, ctx, s, "cron-dispatcher", "b", leaseLong) {
			t.Errorf("a renew of a free lease left it held")
		}
	})

	each("leases.release", func(t T, ctx context.Context, s tarodomain.LeaseStore, _ leaseClock) {
		if !acquire(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Fatalf("acquiring a free lease failed")
		}
		noErr(t, s.Release(ctx, "sequencer", "b"))
		if acquire(t, ctx, s, "sequencer", "c", leaseLong) {
			t.Errorf("a release by another holder freed the lease")
		}
		if !renew(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("a release by another holder took the lease from its holder")
		}
		noErr(t, s.Release(ctx, "sequencer", "a"))
		if renew(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("renewed a released lease")
		}
		if !acquire(t, ctx, s, "sequencer", "c", leaseLong) {
			t.Errorf("a released lease is still held")
		}
		// Releasing a lease nobody holds is a no-op.
		noErr(t, s.Release(ctx, "cron-dispatcher", "a"))
		noErr(t, s.Release(ctx, "cron-dispatcher", "a"))
	})

	each("of racing holders exactly one acquires", func(t T, ctx context.Context, s tarodomain.LeaseStore, _ leaseClock) {
		const racers = 8
		won := make([]bool, racers)
		errs := make([]error, racers)
		var wg sync.WaitGroup
		for i := 0; i < racers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				won[i], errs[i] = s.Acquire(ctx, "sequencer", string(rune('a'+i)), leaseLong)
			}()
		}
		wg.Wait()
		wins := 0
		for i := range won {
			noErr(t, errs[i])
			if won[i] {
				wins++
			}
		}
		if wins != 1 {
			t.Errorf("%d holders acquired one lease", wins)
		}
	})

	each("an empty name or holder, or a ttl that isn't positive, is rejected", func(t T, ctx context.Context, s tarodomain.LeaseStore, _ leaseClock) {
		for _, c := range []struct {
			name, holder string
			ttl          time.Duration
		}{{"", "a", leaseLong}, {"sequencer", "", leaseLong}, {"sequencer", "a", 0}, {"sequencer", "a", -time.Second}} {
			if _, err := s.Acquire(ctx, c.name, c.holder, c.ttl); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
				t.Errorf("Acquire(%q, %q, %v): err = %v", c.name, c.holder, c.ttl, err)
			}
			if _, err := s.Renew(ctx, c.name, c.holder, c.ttl); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
				t.Errorf("Renew(%q, %q, %v): err = %v", c.name, c.holder, c.ttl, err)
			}
		}
		for _, c := range [][2]string{{"", "a"}, {"sequencer", ""}} {
			if err := s.Release(ctx, c[0], c[1]); !hasCode(err, tarodomain.CodeInvalidConfiguration) {
				t.Errorf("Release(%q, %q): err = %v", c[0], c[1], err)
			}
		}
		if !acquire(t, ctx, s, "sequencer", "a", leaseLong) {
			t.Errorf("a rejected call left the lease held")
		}
	})
}
