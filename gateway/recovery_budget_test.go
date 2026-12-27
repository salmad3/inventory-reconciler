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
