package main

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// A storage outage is shared by all workers on one gateway. After the first
// failure only one admitted request at a time can test recovery. A write
// is never dispatched twice. Both the waiters and the probe hold their usual
// admission slots, including the per-certificate limit.
const storageWait = 3500 * time.Millisecond

func validStorageWait(d time.Duration) bool {
	return d > 0 && d <= 9*time.Second
}

func (g *gateway) storageDeadline(start time.Time) time.Time {
	if g.storageWait == 0 {
		return start.Add(storageWait)
	}
	return start.Add(g.storageWait)
}

// A longer recovery window borrows time from the worker, never from
// the sender's response budget. The worker keeps its own nine-second cap.
func deliveryContext(parent context.Context, start time.Time) (context.Context, context.CancelFunc) {
	return context.WithDeadline(parent, start.Add(13*time.Second))
}

type storageGate struct {
	mu         sync.Mutex
	generation uint64
	changed    chan struct{}
	probing    bool
	delay      time.Duration
	next       time.Time
}

type permit struct {
	generation uint64
	waited     bool
	probe      bool
}

// In the healthy state no timer or channel is needed. A stale completion
// cannot reset the cooldown or release the next generation's waiters.
func (g *storageGate) enter(ctx context.Context, deadline time.Time) (permit, bool) {
	var p permit
	for {
		g.mu.Lock()
		p.generation = g.generation
		if ctx.Err() != nil || ((g.changed != nil || p.waited) && !time.Now().Before(deadline)) {
			g.mu.Unlock()
			return p, false
		}
		if g.changed == nil {
			g.mu.Unlock()
			return p, true
		}
		p.waited = true
		wake := deadline
		if !g.probing {
			if !time.Now().Before(g.next) {
				g.probing = true
				p.probe = true
				g.mu.Unlock()
				return p, true
			}
			if g.next.Before(wake) {
				wake = g.next
			}
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return p, false
		case <-changed:
		case <-time.After(time.Until(wake)):
		}
	}
}

// Once a worker has found an outage, check the store without forwarding
// another body. Each failed check consumes part of the original admission
// budget. Even a successful check admits just one review. Its verified
// receipt is the only signal that can release other callers.
func (g *storageGate) await(ctx context.Context, deadline time.Time, ready func(context.Context) bool) (permit, bool) {
	checked := false
	for {
		if checked && !time.Now().Before(deadline) {
			return permit{}, false
		}
		p, ok := g.enter(ctx, deadline)
		p.waited = p.waited || checked
		if !ok || !p.probe {
			return p, ok
		}
		probe, cancel := context.WithDeadline(ctx, deadline)
		available := ready(probe) && probe.Err() == nil && time.Now().Before(deadline)
		cancel()
		if available {
			return p, true
		}
		g.finish(p, true, false)
		checked = true
	}
}

// Only a failed read-only standby lookup can re-enter the gate. Reuse
// the original admission slot and deadlines. A connection failure may be
// a topology change. Leave that recovery to the sender and its pinned route.
func (g *storageGate) deliver(ctx context.Context, deadline time.Time, ready func(context.Context) bool, authorized func() bool, submit func() decision) decision {
	retry := false
	for {
		p, ok := g.await(ctx, deadline, ready)
		if !ok {
			cause := "storage_wait_timeout"
			if ctx.Err() != nil {
				cause = "worker_cancelled"
			}
			return decision{Status: 503, Cause: cause}
		}
		if (p.waited || retry) && !authorized() {
			denied := decision{Status: 403}
			g.complete(p, denied)
			return denied
		}
		result := submit()
		g.complete(p, result)
		if retry || p.waited || deliveryCause(result) != "standby_lookup" || !time.Now().Before(deadline) {
			return result
		}
		retry = true
		slog.Info("standby lookup deferred")
	}
}

func (g *storageGate) complete(p permit, r decision) {
	var outage bool
	switch deliveryCause(r) {
	case "connection_lookup", "standby_lookup", "database_connection", "database_shutdown", "database_starting", "primary_guard", "standby_guard":
		outage = true
	}
	g.finish(p, outage, (r.Status == 200 || r.Status == 201) && r.Receipt != "")
}

func (g *storageGate) finish(p permit, outage, confirmed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if p.generation != g.generation {
		return
	}
	if !outage && g.changed == nil {
		return
	}

	g.generation++
	if g.changed != nil {
		close(g.changed)
	}
	g.probing = false
	switch {
	case outage:
		g.delay = min(750*time.Millisecond, max(150*time.Millisecond, 2*g.delay))
		g.next = time.Now().Add(g.delay)
	case confirmed:
		g.delay = 0
		g.changed = nil
		return
	default:
		// A rejected or disconnected probe says nothing about the store.
		// Let another request try immediately.
		g.next = time.Time{}
	}
	g.changed = make(chan struct{})
}
