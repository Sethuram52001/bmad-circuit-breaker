package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Sethuram52001/bmad-circuit-breaker"
)

func main() {
	const cooldown = time.Second
	breaker, err := circuitbreaker.New(2, cooldown)
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	unavailable := errors.New("simulated dependency unavailable")
	failing := func(context.Context) error { return unavailable }
	recovered := func(context.Context) error { return nil }

	fmt.Printf("First failure: %v\n", breaker.Execute(ctx, failing))
	tripErr := breaker.Execute(ctx, failing)
	cooldownErr := breaker.Execute(ctx, recovered)
	fmt.Printf("Second failure trips the breaker: %v\n", tripErr)
	if cooldownErr != circuitbreaker.ErrRejected {
		log.Fatalf("Expected cooldown rejection, got %v", cooldownErr)
	}
	fmt.Printf("Call during cooldown: %v\n", cooldownErr)
	time.Sleep(cooldown)

	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	probeResult := make(chan error, 1)
	go func() {
		probeResult <- breaker.Execute(ctx, func(context.Context) error {
			close(probeStarted)
			<-releaseProbe
			return nil
		})
	}()
	select {
	case <-probeStarted:
	case err := <-probeResult:
		log.Fatalf("Expected a recovery probe, got %v", err)
	}
	probeRejection := breaker.Execute(ctx, recovered)
	close(releaseProbe)
	if probeRejection != circuitbreaker.ErrRejected {
		log.Fatalf("Expected rejection during the recovery probe, got %v", probeRejection)
	}
	fmt.Printf("Call during the recovery probe: %v\n", probeRejection)
	if err := <-probeResult; err != nil {
		log.Fatal(err)
	}
	fmt.Println("Recovery probe succeeded")
	if err := breaker.Execute(ctx, recovered); err != nil {
		log.Fatal(err)
	}
	fmt.Println("Next call succeeded with the breaker closed")
	metrics := breaker.Metrics()
	fmt.Printf("Transitions: Closed to Open=%d, Open to Half-open=%d, Half-open to Closed=%d, Half-open to Open=%d\n",
		metrics.ClosedToOpen, metrics.OpenToHalfOpen, metrics.HalfOpenToClosed, metrics.HalfOpenToOpen)
}
