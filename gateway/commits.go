package main

import (
	"context"
	"log/slog"
	"slices"
	"time"
)

type delivery struct {
	ctx     context.Context
	pin, id string
	body    []byte
	done    chan decision
}

// Only admitted calls can queue here. Never wait to fill a group. A single
// worker takes the oldest contiguous prefix that fits the pipe's byte limit.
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

func (pool *workerPool) drainGroups(w worker) {
	for {
		pool.mu.Lock()
		if len(pool.waiting) == 0 {
			pool.busy = false
			pool.mu.Unlock()
			return
		}
		n := commitPrefix(pool.waiting)
		batch := slices.Clone(pool.waiting[:n])
		pool.waiting = slices.Delete(pool.waiting, 0, n)
		pool.mu.Unlock()
		batch = slices.DeleteFunc(batch, func(r *delivery) bool {
			if r.ctx.Err() == nil {
				return false
			}
			r.done <- queueInterrupted(r.ctx)
			return true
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
