package main

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"
)

type admission struct {
	sync.Mutex
	counts              map[string]int
	active              int
	waiting             []chan struct{}
	adaptive            bool
	limit, slow, fast   int
	changed, lastSample time.Time
}

func (a *admission) enter(pin string) bool {
	return a.acquire(context.Background(), pin, 0)
}

// A short burst can clear before an HTTP retry would even start. Reserve
// per-certificate capacity while waiting, without reading the body. A worker
// hands off its slot to the oldest waiter while holding the same lock.
func (a *admission) acquire(ctx context.Context, pin string, limit time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	a.Lock()
	if a.counts[pin] >= perCertificate || (a.active >= a.capacity() && (limit <= 0 || len(a.waiting) >= maxWorkers)) {
		a.Unlock()
		return false
	}
	if a.counts == nil {
		a.counts = make(map[string]int)
	}
	a.counts[pin]++
	if a.active < a.capacity() {
		a.active++
		a.Unlock()
		return true
	}
	ready := make(chan struct{})
	deadline := time.Now().Add(limit)
	a.waiting = append(a.waiting, ready)
	a.Unlock()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-ready:
		if ctx.Err() == nil && !time.Now().After(deadline) {
			return true
		}
	case <-ctx.Done():
	case <-timer.C:
	}
	a.Lock()
	defer a.Unlock()
	a.releasePin(pin)
	if i := slices.Index(a.waiting, ready); i >= 0 {
		a.waiting = slices.Delete(a.waiting, i, i+1)
	} else {
		// Cancellation lost a race with handoff. Pass the slot on exactly once.
		a.passSlot()
	}
	return false
}

func (a *admission) releasePin(pin string) {
	a.counts[pin]--
	if a.counts[pin] == 0 {
		delete(a.counts, pin)
	}
}

func (a *admission) capacity() int {
	if a.limit == 0 {
		return maxWorkers
	}
	return a.limit
}

// A contraction never revokes an in-flight lease. On expansion, give any
// new slots to existing waiters before letting a new arrival take one.
func (a *admission) dispatch() {
	for a.active < a.capacity() && len(a.waiting) > 0 {
		next := a.waiting[0]
		a.waiting = slices.Delete(a.waiting, 0, 1)
		a.active++
		close(next)
	}
}

func (a *admission) passSlot() {
	a.active--
	a.dispatch()
}

const (
	minimumWorkers    = 4
	slowService       = 750 * time.Millisecond
	fastService       = 125 * time.Millisecond
	admissionCooldown = time.Second
)

// Use worker service time only. Uploads, gate waits and rejected reviews
// cannot teach the controller that the database is slow or healthy.
func (a *admission) observe(start time.Time, r decision) {
	if !a.adaptive {
		return
	}
	timeout := r.Status == 503 && (r.Cause == "delivery_lock_timeout" || r.Cause == "worker_timeout" || r.Cause == "queue_timeout")
	if !timeout && ((r.Status != 200 && r.Status != 201) || r.Receipt == "") {
		return
	}
	now := time.Now()
	a.Lock()
	previous := a.capacity()
	a.sample(start, now, timeout)
	limit := a.capacity()
	a.Unlock()
	if limit != previous {
		slog.Info("admission changed", "previous", previous, "workers", limit)
	}
}

// Ignore completions from an earlier window. A timeout or two consecutive
// slow receipts halve the limit. Eight consecutive fast receipts earn back
// one slot. Quiet periods break a streak and never imply recovery.
func (a *admission) sample(start, now time.Time, timeout bool) {
	if start.Before(a.changed) || now.Before(a.lastSample) {
		return
	}
	if now.Sub(a.lastSample) > 2*time.Second {
		a.fast, a.slow = 0, 0
	}
	a.lastSample = now
	elapsed := now.Sub(start)
	switch {
	case timeout || elapsed >= slowService:
		a.fast = 0
		a.slow = min(a.slow+1, 2)
	case elapsed <= fastService:
		a.slow = 0
		a.fast = min(a.fast+1, 8)
	default:
		a.slow, a.fast = 0, 0
	}
	if now.Sub(a.changed) < admissionCooldown {
		return
	}
	current := a.capacity()
	switch {
	case (timeout || a.slow >= 2) && current > minimumWorkers:
		a.limit = max(minimumWorkers, current/2)
	case a.fast >= 8 && current < maxWorkers:
		a.limit = current + 1
	default:
		return
	}
	a.fast, a.slow = 0, 0
	a.changed = now
	a.dispatch()
}

func (a *admission) leave(pin string) {
	a.Lock()
	defer a.Unlock()
	a.releasePin(pin)
	a.passSlot()
}
