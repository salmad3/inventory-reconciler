package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestRecoveryBudgetLeavesTimeForReply(t *testing.T) {
	for _, wait := range []time.Duration{-1, 0, 9*time.Second + 1} {
		if validStorageWait(wait) {
			t.Fatal("accepted invalid wait", wait)
		}
	}
	for _, wait := range []time.Duration{storageWait, 9 * time.Second} {
		if !validStorageWait(wait) {
			t.Fatal("rejected bounded wait", wait)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		g := gateway{storageWait: 9 * time.Second}
		if d := new(gateway).storageDeadline(start); d.Sub(start) != storageWait {
			t.Fatal("changed default")
		}
		g.storage.complete(permit{}, decision{Status: 503, Cause: "standby_guard"})
		p, ok := g.storage.await(t.Context(), g.storageDeadline(start), func(ctx context.Context) bool {
			return time.Since(start) >= 6*time.Second
		})
		if !ok || !p.waited || !p.probe {
			t.Fatal("six-second recovery failed")
		}
		g.storage.complete(p, decision{Status: 201, Receipt: "verified"})
		time.Sleep(start.Add(9 * time.Second).Sub(time.Now()))
		ctx, cancel := deliveryContext(t.Context(), start)
		defer cancel()
		deadline, ok := ctx.Deadline()
		if !ok || deadline.Sub(start) != 13*time.Second || deadline.Sub(time.Now()) != 4*time.Second || deadline.Sub(start) >= transport(nil).ResponseHeaderTimeout {
			t.Fatal("unbounded worker after waiting", deadline)
		}
		fast, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		limited, finish := deliveryContext(fast, start)
		defer finish()
		if d, _ := limited.Deadline(); d.Sub(time.Now()) != time.Second {
			t.Fatal("extended client deadline")
		}
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if ctx.Err() != context.DeadlineExceeded {
			t.Fatal("did not cap dispatch")
		}
	})
}

func TestGatewayStartupPreservesTheReadinessTarget(t *testing.T) {
	for _, delay := range []time.Duration{time.Second, 6 * time.Second, 2 * workerBudget} {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			elapsed, err := awaitGateway(t.Context(), nil, func(context.Context) bool { return time.Since(start) >= delay })
			if elapsed != delay || (err != nil) != (delay == 2*workerBudget) || (elapsed > gatewayStartTarget) != (delay > 5*time.Second) {
				t.Fatal(delay, elapsed, err)
			}
		})
	}
}

func TestGatewayStartupStopsOnExitAndCancellation(t *testing.T) {
	for _, exit := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			done := make(chan struct{})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				time.Sleep(101 * time.Millisecond)
				if exit {
					close(done)
				} else {
					cancel()
				}
			}()
			elapsed, err := awaitGateway(ctx, done, func(context.Context) bool { return false })
			if elapsed != 101*time.Millisecond || err == nil {
				t.Fatal(elapsed, err)
			}
		})
	}
}

func TestStartupFailureAllowsOnlyKnownStages(t *testing.T) {
	for raw, want := range map[string]string{
		"receiver preflight failed\n":             "preflight",
		"private\nreceiver warmup failed\n":       "warmup",
		"private listener stopped unexpectedly\n": "unknown",
		"receiver preflight failed\nprivate\n":    "unknown",
		"private receiver warmup failed\n":        "unknown",
		"unable to bind private listener\n":       "listen",
	} {
		if got := startupStage(raw); got != want {
			t.Fatal("incorrect startup stage", got)
		}
	}
}

func TestPreflightReportsOnlyKnownCauses(t *testing.T) {
	for raw, want := range map[string]string{
		"database_connect_timeout\n": "database_connect_timeout",
		"database_connection\n":      "database_connection",
		"statement_cancelled\n":      "statement_cancelled",
		"primary_guard\n":            "primary_guard",
		"private\nprimary_guard\n":   "unclassified",
		"untrusted\n":                "unclassified",
		"":                           "unclassified",
	} {
		if got := preflightCause([]byte(raw)); got != want {
			t.Fatal("incorrect preflight cause", got)
		}
		if got := startupStage("earlier output\nreceiver preflight failed: " + want + "\n"); got != "preflight "+want {
			t.Fatal("lost preflight category", got)
		}
	}
}

func TestRecoveryAuditRetriesOnlyTransientPreflightFailures(t *testing.T) {
	for stage, want := range map[string]bool{
		"preflight worker_timeout": true,
		"worker_timeout":           false, "warmup worker_timeout": false,
		"preflight worker_protocol": false, "preflight storage_placement": false,
		"preflight database_connect_timeout": true,
		"preflight database_connection":      true, "preflight database_starting": true,
		"preflight statement_cancelled": true, "preflight lock_timeout": true,
		"preflight primary_guard": false, "preflight standby_guard": false,
		"preflight unclassified": false, "listen": false, "warmup": false, "unknown": false,
	} {
		if retryStart(stage) != want {
			t.Fatal("unexpected restart policy", stage)
		}
	}
}
