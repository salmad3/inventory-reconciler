package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func saturated(t *testing.T) *admission {
	t.Helper()
	a := &admission{}
	for i := range maxWorkers {
		if !a.enter(uuid(i + 1)) {
			t.Fatal("early refusal")
		}
	}
	return a
}

func TestAdmissionWaitIsFIFOAndBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := saturated(t)
		grants := make(chan int, maxWorkers)
		for i := range maxWorkers {
			go func() {
				if a.acquire(t.Context(), uuid(100+i/2), 100*time.Millisecond) {
					grants <- i
				}
			}()
			synctest.Wait()
			if i == 1 && a.acquire(t.Context(), uuid(100), time.Millisecond) {
				t.Fatal("certificate exceeded its allowance")
			}
		}
		if len(a.waiting) != maxWorkers || a.acquire(t.Context(), sampleID, time.Second) {
			t.Fatal("wait list exceeded its bound")
		}
		for i := range maxWorkers {
			a.leave(uuid(i + 1))
			synctest.Wait()
			if got := <-grants; got != i {
				t.Fatal("out of order", got)
			}
		}
		for i := range maxWorkers {
			a.leave(uuid(100 + i/2))
		}
		if a.active != 0 || len(a.counts) != 0 || len(a.waiting) != 0 {
			t.Fatal("leaked admission state")
		}
	})
}

func TestAdmissionTimeoutAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := saturated(t)
		began := time.Now()
		if a.acquire(t.Context(), sampleID, 80*time.Millisecond) || time.Since(began) != 80*time.Millisecond {
			t.Fatal("missed deadline")
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan bool, 1)
		go func() { done <- a.acquire(ctx, sampleID, time.Second) }()
		synctest.Wait()
		a.Lock()
		cancel()
		a.releasePin(uuid(1))
		a.passSlot()
		a.Unlock()
		if <-done || len(a.waiting) != 0 || a.counts[sampleID] != 0 || a.active != maxWorkers-1 {
			t.Fatal("canceled handoff leaked a slot")
		}
		if !a.enter(sampleID) {
			t.Fatal("capacity not restored")
		}
	})
}

func TestAdaptiveWindowIgnoresStaleAndUnverifiedResponses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &admission{adaptive: true}
		good := decision{Status: 201, Receipt: "verified"}
		observe := func(d time.Duration, r decision) { a.observe(time.Now().Add(-d), r) }
		for _, r := range []decision{{Status: 201}, {Status: 422}, {Status: 429}, {Status: 503, Cause: "database_connection"}, {Status: 503, Cause: "storage_wait_timeout"}, {Status: 503, Cause: "worker_cancelled"}} {
			for range 3 {
				observe(time.Second, r)
			}
		}
		observe(slowService, good)
		if a.capacity() != maxWorkers {
			t.Fatal("spurious contraction")
		}
		before := time.Now()
		time.Sleep(time.Millisecond)
		observe(slowService, good)
		if a.capacity() != minimumWorkers {
			t.Fatal("lost congestion evidence")
		}
		time.Sleep(2 * time.Second)
		for range 10 {
			a.observe(before, good)
		}
		for range 7 {
			observe(time.Millisecond, good)
		}
		if a.capacity() != minimumWorkers {
			t.Fatal("pre-change outcome influenced recovery")
		}
		time.Sleep(3 * time.Second)
		observe(time.Millisecond, good)
		if a.capacity() != minimumWorkers {
			t.Fatal("idle treated as proof of recovery")
		}
		for n := minimumWorkers + 1; n <= maxWorkers; n++ {
			time.Sleep(time.Second)
			for range 20 {
				observe(time.Millisecond, good)
			}
			if a.capacity() != n {
				t.Fatal("expected at most one slot per cooldown", n, a.capacity())
			}
		}
		time.Sleep(2 * time.Second)
		observe(time.Second, decision{Status: 503, Cause: "delivery_lock_timeout"})
		if a.capacity() != minimumWorkers {
			t.Fatal("lock timeout ignored")
		}
	})
}

func TestAdaptiveHandoffDrainsExcessAndPreservesFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := saturated(t)
		a.adaptive = true
		granted := make(chan int, 2)
		for i := range 2 {
			go func() {
				if a.acquire(t.Context(), uuid(50+i), 5*time.Second) {
					granted <- i
				}
			}()
			synctest.Wait()
		}
		a.observe(time.Now().Add(-time.Second), decision{Status: 503, Cause: "worker_timeout"})
		for i := range maxWorkers - minimumWorkers {
			a.leave(uuid(i + 1))
		}
		synctest.Wait()
		if a.active != minimumWorkers || len(granted) != 0 || a.enter(uuid(111)) {
			t.Fatal("shrink admitted excess work")
		}
		time.Sleep(2 * time.Second)
		for range 8 {
			a.observe(time.Now().Add(-time.Millisecond), decision{Status: 200, Receipt: "ok"})
		}
		synctest.Wait()
		if len(granted) != 1 || <-granted != 0 {
			t.Fatal("expansion bypassed waiting request")
		}
		a.leave(uuid(50))
		synctest.Wait()
		if len(granted) != 1 || <-granted != 1 {
			t.Fatal("handoff lost a waiter")
		}
		a.leave(uuid(51))
		for i := maxWorkers - minimumWorkers; i < maxWorkers; i++ {
			a.leave(uuid(i + 1))
		}
		if a.active != 0 || len(a.counts) != 0 || len(a.waiting) != 0 {
			t.Fatal("leaked adaptive reservation")
		}
	})
}

func TestAdaptiveWindowToleratesShortCommitBursts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &admission{adaptive: true}
		good := decision{Status: 201, Receipt: "ok"}
		for range 8 {
			a.observe(time.Now().Add(-350*time.Millisecond), good)
		}
		if a.capacity() != maxWorkers {
			t.Fatal("short burst cut worker capacity")
		}
		for range 2 {
			a.observe(time.Now().Add(-800*time.Millisecond), good)
		}
		if a.capacity() != minimumWorkers {
			t.Fatal("slow commits ignored")
		}
		time.Sleep(2 * time.Second)
		for range 16 {
			a.observe(time.Now().Add(-350*time.Millisecond), good)
		}
		if a.capacity() != minimumWorkers {
			t.Fatal("grew while still congested")
		}
	})
}

func TestLoadAdmissionDefaultsToFixedSlots(t *testing.T) {
	t.Setenv("LOAD_ADAPTIVE", "")
	if loadAdaptive(t) {
		t.Fatal("unrequested feedback loop")
	}
	t.Setenv("LOAD_ADAPTIVE", "1")
	if !loadAdaptive(t) {
		t.Fatal("ignored opt-in")
	}
}
