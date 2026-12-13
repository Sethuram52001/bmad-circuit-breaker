// Package circuitbreaker limits calls to a failing dependency.
package circuitbreaker

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrRejected indicates that the breaker denied admission to the operation.
var ErrRejected = errors.New("circuit breaker rejected operation")

type state uint8

const (
	closed state = iota
	open
	halfOpen
)

// Metrics holds the cumulative transition counts for one breaker.
type Metrics struct {
	ClosedToOpen     uint64
	OpenToHalfOpen   uint64
	HalfOpenToClosed uint64
	HalfOpenToOpen   uint64
}

// Breaker controls access to one dependency. Construct it with New.
type Breaker struct {
	mu               sync.Mutex
	failureThreshold int
	cooldown         time.Duration
	now              func() time.Time

	state      state
	generation uint64
	failures   int
	probeAt    time.Time
	metrics    Metrics
}

// New constructs a closed breaker. Both failureThreshold and cooldown must
// be positive.
func New(failureThreshold int, cooldown time.Duration) (*Breaker, error) {
	if failureThreshold <= 0 || cooldown <= 0 {
		return nil, errors.New("failure threshold and cooldown must be positive")
	}
	return &Breaker{failureThreshold: failureThreshold, cooldown: cooldown, now: time.Now}, nil
}

// Metrics returns a consistent copy of the breaker's transition counts.
// Counts start at zero and can be read while operations are running.
func (b *Breaker) Metrics() Metrics {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.metrics
}

// Execute passes ctx through to the operation if admitted and returns the
// operation's error unchanged. Every error counts as a failure, including
// cancellation and deadline errors, unless the breaker changed state while the
// operation ran. If admission is denied, Execute returns ErrRejected without
// invoking the operation.
func (b *Breaker) Execute(ctx context.Context, operation func(context.Context) error) error {
	b.mu.Lock()
	switch b.state {
	case halfOpen:
		b.mu.Unlock()
		return ErrRejected
	case open:
		if b.now().Before(b.probeAt) {
			b.mu.Unlock()
			return ErrRejected
		}
		b.transition(halfOpen)
	}
	generation := b.generation
	probe := b.state == halfOpen
	b.mu.Unlock()

	if probe {
		// If the operation panics, report failure without intercepting the panic.
		succeeded := false
		defer func() { b.complete(generation, succeeded) }()
		err := operation(ctx)
		succeeded = err == nil
		return err
	}

	err := operation(ctx)
	b.complete(generation, err == nil)
	return err
}

func (b *Breaker) complete(generation uint64, succeeded bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if generation != b.generation {
		return
	}
	if succeeded {
		b.failures = 0
		if b.state == halfOpen {
			b.transition(closed)
		}
		return
	}
	if b.state == halfOpen {
		b.transition(open)
		return
	}
	b.failures++
	if b.failures >= b.failureThreshold {
		b.transition(open)
	}
}

// transition is called with mu held.
func (b *Breaker) transition(next state) {
	switch next {
	case closed:
		b.metrics.HalfOpenToClosed++
	case open:
		if b.state == halfOpen {
			b.metrics.HalfOpenToOpen++
		} else {
			b.metrics.ClosedToOpen++
		}
	case halfOpen:
		b.metrics.OpenToHalfOpen++
	}
	b.state = next
	b.generation++
	if next == open {
		b.probeAt = b.now().Add(b.cooldown)
	}
}
