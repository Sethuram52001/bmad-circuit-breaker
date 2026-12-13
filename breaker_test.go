package circuitbreaker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

const testCooldown = time.Minute

var errDependency = errors.New("dependency failed")

type fakeClock struct {
	mu sync.Mutex
	at time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

func newTestBreaker(t *testing.T, threshold int) (*Breaker, *fakeClock) {
	t.Helper()
	b, err := New(threshold, testCooldown)
	if err != nil {
		t.Fatal(err)
	}
	clock := &fakeClock{at: time.Unix(0, 0)}
	b.now = clock.now
	return b, clock
}

func run(t *testing.T, b *Breaker, outcome error) {
	t.Helper()
	if got := b.Execute(t.Context(), func(context.Context) error { return outcome }); got != outcome {
		t.Fatalf("Execute returned %v, want %v", got, outcome)
	}
}

func reject(t *testing.T, b *Breaker) {
	t.Helper()
	err := b.Execute(t.Context(), func(context.Context) error {
		t.Fatal("rejected operation ran")
		return nil
	})
	if err != ErrRejected {
		t.Fatalf("Execute returned %v, want ErrRejected", err)
	}
}

func TestNew(t *testing.T) {
	for _, tc := range []struct {
		threshold int
		cooldown  time.Duration
	}{
		{0, time.Second},
		{-1, time.Second},
		{1, 0},
		{1, -time.Second},
	} {
		if _, err := New(tc.threshold, tc.cooldown); err == nil {
			t.Errorf("New(%d, %s) accepted invalid configuration", tc.threshold, tc.cooldown)
		}
	}
}

func TestExecutePassesContextAndCountsErrors(t *testing.T) {
	b, _ := newTestBreaker(t, 2)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	calls := 0
	err := b.Execute(ctx, func(got context.Context) error {
		calls++
		if got != ctx {
			t.Error("operation received a different context")
		}
		return context.Canceled
	})
	if calls != 1 || err != context.Canceled {
		t.Fatalf("operation ran %d times and Execute returned %v", calls, err)
	}
	run(t, b, context.DeadlineExceeded)
	reject(t, b)
}

func TestStreakResetAndInstanceIsolation(t *testing.T) {
	b, _ := newTestBreaker(t, 2)
	other, _ := newTestBreaker(t, 2)
	run(t, b, errDependency)
	run(t, b, nil)
	run(t, b, errDependency)
	run(t, b, errDependency)
	reject(t, b)
	run(t, other, nil)
	if got := other.Metrics(); got != (Metrics{}) {
		t.Fatalf("second breaker inherited metrics: %+v", got)
	}
}

func TestMetricsAccumulateAcrossCycles(t *testing.T) {
	b, clock := newTestBreaker(t, 1)
	for range 2 {
		run(t, b, errDependency)
		clock.advance(testCooldown)
		run(t, b, errDependency)
		clock.advance(testCooldown)
		run(t, b, nil)
	}
	want := Metrics{ClosedToOpen: 2, OpenToHalfOpen: 4, HalfOpenToClosed: 2, HalfOpenToOpen: 2}
	if got := b.Metrics(); got != want {
		t.Fatalf("metrics after two cycles = %+v, want %+v", got, want)
	}
}

func TestProbeContentionAndRecovery(t *testing.T) {
	b, clock := newTestBreaker(t, 2)
	initial := b.Metrics()
	if initial != (Metrics{}) {
		t.Fatalf("initial metrics = %+v, want zero", initial)
	}
	run(t, b, errDependency)
	clock.advance(time.Second)
	finishTrip := holdCall(t, b, errDependency)
	clock.advance(time.Second)
	finishTrip()
	clock.advance(testCooldown - time.Nanosecond)
	reject(t, b)
	clock.advance(time.Nanosecond)

	const callers = 16
	start := make(chan struct{})
	entered := make(chan struct{}, callers)
	release := make(chan struct{})
	results := make(chan error, callers)
	var workers sync.WaitGroup
	t.Cleanup(func() {
		close(release)
		workers.Wait()
	})
	for range callers {
		workers.Go(func() {
			<-start
			snapshot := b.Metrics()
			if snapshot.ClosedToOpen != 1 || snapshot.OpenToHalfOpen > 1 || snapshot.HalfOpenToClosed != 0 || snapshot.HalfOpenToOpen != 0 {
				t.Errorf("unexpected metrics during contention: %+v", snapshot)
			}
			results <- b.Execute(t.Context(), func(context.Context) error {
				entered <- struct{}{}
				<-release
				return nil
			})
		})
	}
	close(start)
	admitted, rejected := 0, 0
	for admitted+rejected < callers {
		select {
		case <-entered:
			admitted++
			if admitted > 1 {
				t.Fatal("more than one probe was admitted")
			}
		case err := <-results:
			if err != ErrRejected {
				t.Fatalf("competing call returned %v, want ErrRejected", err)
			}
			rejected++
		}
	}
	if admitted != 1 {
		t.Fatal("no probe was admitted")
	}
	probing := b.Metrics()
	if want := (Metrics{ClosedToOpen: 1, OpenToHalfOpen: 1}); probing != want {
		t.Fatalf("metrics while probing = %+v, want %+v", probing, want)
	}
	// Send a value to release this probe. Cleanup closes the channel on failure.
	release <- struct{}{}
	if err := <-results; err != nil {
		t.Fatalf("probe returned %v", err)
	}
	run(t, b, errDependency)
	run(t, b, nil)
	recovered := b.Metrics()
	if want := (Metrics{ClosedToOpen: 1, OpenToHalfOpen: 1, HalfOpenToClosed: 1}); recovered != want {
		t.Fatalf("metrics after recovery = %+v, want %+v", recovered, want)
	}
}

func TestFailedProbeRestartsCooldownAtCompletion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		panics bool
	}{
		{name: "error"},
		{name: "panic", panics: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, clock := newTestBreaker(t, 1)
			run(t, b, errDependency)
			clock.advance(testCooldown)

			if tc.panics {
				func() {
					defer func() {
						if got := recover(); got != errDependency {
							t.Errorf("panic value = %v, want %v", got, errDependency)
						}
					}()
					_ = b.Execute(t.Context(), func(context.Context) error {
						clock.advance(testCooldown)
						panic(errDependency)
					})
				}()
			} else {
				err := b.Execute(t.Context(), func(context.Context) error {
					clock.advance(testCooldown)
					return context.Canceled
				})
				if err != context.Canceled {
					t.Fatalf("probe returned %v, want context.Canceled", err)
				}
			}
			reject(t, b)
			clock.advance(testCooldown - time.Nanosecond)
			reject(t, b)
			clock.advance(time.Nanosecond)
			run(t, b, nil)
			run(t, b, nil)
			if got, want := b.Metrics(), (Metrics{ClosedToOpen: 1, OpenToHalfOpen: 2, HalfOpenToClosed: 1, HalfOpenToOpen: 1}); got != want {
				t.Fatalf("metrics = %+v, want %+v", got, want)
			}
		})
	}
}

func holdCall(t *testing.T, b *Breaker, outcome error) func() {
	t.Helper()
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	var got error
	var releaseOnce sync.Once
	finish := func() {
		releaseOnce.Do(func() { close(release) })
		<-done
	}
	t.Cleanup(finish)
	go func() {
		defer close(done)
		got = b.Execute(t.Context(), func(context.Context) error {
			close(started)
			<-release
			return outcome
		})
	}()
	select {
	case <-started:
	case <-done:
		t.Fatalf("held operation was not admitted: %v", got)
	}
	return func() {
		t.Helper()
		finish()
		if got != outcome {
			t.Fatalf("held call returned %v, want %v", got, outcome)
		}
	}
}

func TestLateClosedCompletion(t *testing.T) {
	for _, phase := range []struct {
		name  string
		state state
	}{
		{"open", open},
		{"half-open", halfOpen},
		{"closed-again", closed},
	} {
		for _, result := range []struct {
			name string
			err  error
		}{
			{"success", nil},
			{"failure", errDependency},
		} {
			t.Run(phase.name+"/"+result.name, func(t *testing.T) {
				b, clock := newTestBreaker(t, 2)
				finishOldCall := holdCall(t, b, result.err)

				// Both operations must finish while the old call is still running.
				run(t, b, errDependency)
				run(t, b, errDependency)
				clock.advance(time.Nanosecond)

				switch phase.state {
				case open:
					reject(t, b)
				case halfOpen:
					clock.advance(testCooldown)
					finishProbe := holdCall(t, b, nil)
					defer finishProbe()
					reject(t, b)
				case closed:
					clock.advance(testCooldown)
					run(t, b, nil)
					run(t, b, errDependency)
				}

				wantFailures, wantProbeAt, wantGeneration := b.failures, b.probeAt, b.generation
				wantMetrics := b.Metrics()
				finishOldCall()
				if got := b.Metrics(); got != wantMetrics {
					t.Fatalf("late completion changed metrics: got %+v, want %+v", got, wantMetrics)
				}
				if b.state != phase.state || b.failures != wantFailures || b.probeAt != wantProbeAt || b.generation != wantGeneration {
					t.Fatalf("late completion modified breaker: state=%d failures=%d probeAt=%s generation=%d", b.state, b.failures, b.probeAt, b.generation)
				}
			})
		}
	}
}
