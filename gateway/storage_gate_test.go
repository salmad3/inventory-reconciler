package main

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestStorageGateSerializesProbesAndIgnoresStaleResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g storageGate
		ctx := t.Context()
		enter := func() permit {
			p, ok := g.enter(ctx, time.Now().Add(storageWait))
			if !ok {
				t.Error("unexpected wait timeout")
			}
			return p
		}
		failure := decision{Status: 503, Cause: "standby_guard"}
		success := decision{Status: 201, Receipt: "verified"}
		a, b := enter(), enter()
		g.complete(a, failure)
		g.complete(b, success)
		arrivals := make(chan permit, 8)
		for range cap(arrivals) {
			go func() { arrivals <- enter() }()
		}
		synctest.Wait()
		if len(arrivals) != 0 {
			t.Fatal("stale success opened the gate")
		}
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		if len(arrivals) != 1 {
			t.Fatal("expected one probe")
		}
		first := <-arrivals
		g.complete(first, failure)
		g.complete(first, success)
		time.Sleep(299 * time.Millisecond)
		synctest.Wait()
		if len(arrivals) != 0 {
			t.Fatal("probe ran during cooldown")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if len(arrivals) != 1 {
			t.Fatal("expected one more probe")
		}
		g.complete(<-arrivals, decision{Status: 403})
		synctest.Wait()
		if len(arrivals) != 1 {
			t.Fatal("rejection stranded waiters or admitted a burst")
		}
		g.complete(<-arrivals, success)
		synctest.Wait()
		if len(arrivals) != 5 {
			t.Fatal("waiters stranded after verified receipt")
		}
		for range 5 {
			g.complete(<-arrivals, success)
		}
		g.complete(a, failure)
		if enter().waited {
			t.Fatal("late failure reopened the outage")
		}
	})
}

func TestStorageGateBoundsWaitAndPreservesProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g storageGate
		start := time.Now()
		ctx := t.Context()
		for _, cause := range []string{"serialization", "lock_timeout", "delivery_lock_timeout", "local_state", "worker_cancelled", "replica_mismatch", "untrusted"} {
			p, ok := g.enter(ctx, start.Add(storageWait))
			if !ok || p.waited {
				t.Fatal("local error affected unrelated requests")
			}
			g.complete(p, decision{Status: 503, Cause: cause})
		}
		g.complete(permit{}, decision{Status: 503, Cause: "database_connection"})
		probe, ok := g.enter(ctx, start.Add(storageWait))
		if !ok || !probe.waited || time.Since(start) != 150*time.Millisecond {
			t.Fatal("unexpected probe")
		}
		cancelled, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if _, ok := g.enter(cancelled, start.Add(storageWait)); ok || time.Since(start) != 200*time.Millisecond {
			t.Fatal("ignored cancellation")
		}
		if _, ok := g.enter(ctx, start.Add(storageWait)); ok || time.Since(start) != storageWait {
			t.Fatal("exceeded wait budget")
		}
		g.complete(probe, decision{Status: 503, Cause: "worker_cancelled"})
		if p, ok := g.enter(ctx, time.Now().Add(storageWait)); !ok || !p.waited || time.Since(start) != storageWait {
			t.Fatal("probe slot leaked")
		}
	})
}

func TestReadOnlyProbeCannotAuthorizeAnUnverifiedBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g storageGate
		g.complete(permit{}, decision{Status: 503, Cause: "primary_guard"})
		end := time.Now().Add(storageWait)
		posts := make(chan permit, 8)
		var attempts atomic.Int32
		var active atomic.Int32
		ready := func(ctx context.Context) bool {
			if got, ok := ctx.Deadline(); !ok || !got.Equal(end) {
				t.Error("lost shared deadline")
			}
			if active.Add(1) != 1 {
				t.Error("overlapping storage checks")
			}
			defer active.Add(-1)
			time.Sleep(5 * time.Millisecond)
			return attempts.Add(1) > 2
		}
		for range cap(posts) {
			go func() {
				p, ok := g.await(t.Context(), end, ready)
				if !ok || !p.waited {
					t.Error("unexpected gate result")
				}
				posts <- p
			}()
		}
		time.Sleep(1200 * time.Millisecond)
		synctest.Wait()
		if attempts.Load() != 3 || len(posts) != 1 {
			t.Fatal("only one real delivery may test recovery", attempts.Load(), len(posts))
		}
		first := <-posts
		if !first.probe {
			t.Fatal("missing probe owner")
		}
		g.complete(first, decision{Status: 409})
		synctest.Wait()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if attempts.Load() != 4 || len(posts) != 1 {
			t.Fatal("conflict released waiters")
		}
		g.complete(<-posts, decision{Status: 200, Receipt: "verified"})
		synctest.Wait()
		if len(posts) != 6 || attempts.Load() != 4 {
			t.Fatal("verified recovery left callers stranded")
		}
		for range 6 {
			p := <-posts
			if p.probe {
				t.Fatal("ordinary waiter became a probe")
			}
			g.complete(p, decision{Status: 201, Receipt: "verified"})
		}
	})
}

func TestReadOnlyProbeSharesDeadlineAndReleasesOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g storageGate
		shouldNotRun := func(context.Context) bool { t.Fatal("healthy request ran an extra check"); return false }
		p, ok := g.await(t.Context(), time.Now().Add(storageWait), shouldNotRun)
		if !ok || p.waited {
			t.Fatal("healthy admission failed")
		}
		g.complete(p, decision{Status: 503, Cause: "database_connection"})
		start := time.Now()
		late := func(ctx context.Context) bool { <-ctx.Done(); return true }
		if _, ok = g.await(t.Context(), start.Add(storageWait), late); ok || time.Since(start) != storageWait {
			t.Fatal("late check admitted a request")
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if _, ok = g.await(ctx, time.Now().Add(storageWait), func(context.Context) bool { cancel(); return true }); ok {
			t.Fatal("cancelled request reached a worker")
		}
		p, ok = g.await(t.Context(), time.Now().Add(storageWait), func(context.Context) bool { return true })
		if !ok || !p.probe {
			t.Fatal("lost recovery slot")
		}
		g.complete(p, decision{Status: 201, Receipt: "verified"})
	})
}
