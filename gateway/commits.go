package main

import (
	"context"
	"log/slog"
	"slices"
	"time"
)

type delivery struct {
	permit  permit
	ctx     context.Context
	pin, id string
	body    []byte
	done    chan decision
}

// Only admitted calls queue here. A single worker takes the oldest
// contiguous prefix that fits the pipe's byte limit.
func commitPrefix(waiting []*delivery) int {
	// The shared lease expires at the earliest deadline. Limit how much
	// time a caller can lose to its neighbors, in either arrival order.
	var first, last time.Time
	remaining := maxBody
	for i, r := range waiting {
		if i == maxWorkers || len(r.body) > remaining {
			return i
		}
		if deadline, ok := r.ctx.Deadline(); ok {
			if first.IsZero() || deadline.Before(first) {
				first = deadline
			}
			if deadline.After(last) {
				last = deadline
			}
			if last.Sub(first) > time.Second {
				return i
			}
		}
		remaining -= len(r.body)
	}
	return len(waiting)
}

func queueInterrupted(ctx context.Context) decision {
	if ctx.Err() == context.DeadlineExceeded {
		return decision{Status: 503, Cause: "queue_timeout"}
	}
	return interrupted(ctx)
}

func (pool *workerPool) enqueue(w worker, r *delivery) decision {
	r.done = make(chan decision, 1)
	pool.mu.Lock()
	pool.waiting = append(pool.waiting, r)
	pool.notify()
	if !pool.busy {
		pool.busy = true
		go pool.drainGroups(w)
	}
	pool.mu.Unlock()
	select {
	case result := <-r.done:
		return result
	case <-r.ctx.Done():
		pool.mu.Lock()
		i := slices.Index(pool.waiting, r)
		if i >= 0 {
			pool.waiting = slices.Delete(pool.waiting, i, i+1)
			pool.notify()
		}
		pool.mu.Unlock()
		// Once dispatched, retain the admission slot until the worker finishes.
		if i >= 0 {
			return queueInterrupted(r.ctx)
		}
		result := <-r.done
		if result.Cause == "queue_timeout" {
			return result
		}
		return interrupted(r.ctx)
	}
}

// Only the draining goroutine waits for a change. A single wakeup covers
// all arrivals and cancellations until it rechecks the queue under mu.
func (pool *workerPool) notify() {
	if pool.wakeup != nil {
		close(pool.wakeup)
		pool.wakeup = nil
	}
}

// Limit how many reviews share an uncertain write. The admission queue
// and the worker protocol keep their existing independent bounds.
func (pool *workerPool) batchLimit() int {
	if pool.groupLimit == 0 {
		return maxWorkers
	}
	return pool.groupLimit
}

// Let callers taking over released slots join the next disk write. A
// single deadline covers the whole group, even if a queued caller leaves.
func (pool *workerPool) gather() {
	if pool.groupWait == 0 {
		return
	}
	end := time.Now().Add(pool.groupWait)
	timer := time.NewTimer(time.Until(end))
	defer timer.Stop()
	pool.mu.Lock()
	defer pool.mu.Unlock()
	for len(pool.waiting) > 0 && len(pool.waiting) < pool.batchLimit() && time.Now().Before(end) {
		if commitPrefix(pool.waiting) != len(pool.waiting) {
			return
		}
		total := 0
		for _, r := range pool.waiting {
			total += len(r.body)
			if deadline, ok := r.ctx.Deadline(); ok && !deadline.After(end) {
				return
			}
		}
		if total >= maxBody {
			return
		}
		changed := make(chan struct{})
		pool.wakeup = changed
		pool.mu.Unlock()
		select {
		case <-timer.C:
		case <-changed:
		}
		pool.mu.Lock()
		pool.wakeup = nil
	}
}

func (pool *workerPool) drainGroups(w worker) {
	for {
		pool.gather()
		pool.mu.Lock()
		if len(pool.waiting) == 0 {
			pool.busy = false
			pool.mu.Unlock()
			return
		}
		n := min(pool.batchLimit(), commitPrefix(pool.waiting))
		batch := slices.Clone(pool.waiting[:n])
		pool.waiting = slices.Delete(pool.waiting, 0, n)
		pool.mu.Unlock()
		batch = slices.DeleteFunc(batch, func(r *delivery) bool {
			if r.ctx.Err() != nil {
				r.done <- queueInterrupted(r.ctx)
				return true
			}
			if !r.permit.current() {
				r.done <- decision{deferred: true}
				return true
			}
			return false
		})
		if len(batch) == 0 {
			continue
		}
		ctx := batch[0].ctx
		var cancel context.CancelFunc
		if len(batch) > 1 {
			// A disconnect cannot kill a different caller's in-flight transaction.
			// Never extend any lease, including time spent behind the previous group.
			var earliest time.Time
			for _, r := range batch {
				deadline, _ := r.ctx.Deadline()
				if earliest.IsZero() || deadline.Before(earliest) {
					earliest = deadline
				}
			}
			ctx, cancel = context.WithDeadline(context.Background(), earliest)
		}
		results := pool.execute(ctx, w, batch)
		if cancel != nil {
			cancel()
		}
		// Publish a storage outage before the next batch can dispatch.
		// The handler's later completion is stale and cannot reopen the gate.
		for i, r := range batch {
			if r.permit.gate != nil && storageOutage(results[i]) {
				r.permit.gate.complete(r.permit, results[i])
			}
		}
		for i, r := range batch {
			r.done <- results[i]
		}
	}
}

// Count only new receipts with validated worker replies. Replays and refusals
// may share the same pipe exchange without inserting a delivery.
func logGroup(logger *slog.Logger, results []decision) {
	created := 0
	for _, r := range results {
		if r.Status == 201 {
			created++
		}
	}
	if created > 0 {
		logger.Info("receiver group", "created", created)
	}
}
