package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestCommitPrefixBounds(t *testing.T) {
	rows := make([]*delivery, maxWorkers+1)
	for i := range rows {
		rows[i] = &delivery{ctx: t.Context(), body: []byte("a")}
	}
	if commitPrefix(rows) != maxWorkers {
		t.Fatal("unbounded worker group")
	}
	rows[1].body = make([]byte, maxBody-1)
	if commitPrefix(rows) != 2 || commitPrefix(rows[1:]) != 2 {
		t.Fatal("aggregate body limit")
	}
	rows[0].body = make([]byte, maxBody)
	if commitPrefix(rows) != 1 {
		t.Fatal("oversized group")
	}
}

func TestCommitQueueCancellationAndReplay(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	pool := &s.g.pool
	if !w.ready(t.Context()) || !pool.warm(t.Context(), w, 1) {
		t.Fatal("group negotiation failed")
	}
	permit := pool.writePermit()
	permit <- struct{}{}
	defer func() {
		select {
		case <-permit:
		default:
		}
	}()
	send := func(ctx context.Context, id string, body []byte) <-chan decision {
		result := make(chan decision, 1)
		go func() { result <- pool.submit(ctx, w, s.pin, id, body) }()
		return result
	}
	await := func(n int) {
		t.Helper()
		limit := time.Now().Add(3 * time.Second)
		for time.Now().Before(limit) {
			pool.mu.Lock()
			ok := len(pool.waiting) == n && len(pool.idle) == 0
			pool.mu.Unlock()
			if ok {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("waiting for %d queued", n)
	}
	first := send(t.Context(), sampleID, s.data)
	await(0)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	cancelled := send(ctx, uuid(19), s.data)
	await(1)
	replay := send(t.Context(), sampleID, s.data)
	await(2)
	conflict := send(t.Context(), sampleID, append(bytes.Clone(s.data), ' '))
	await(3)
	secondID := uuid(23)
	put(t, filepath.Join(s.state, "registers", partnerID, secondID+".json"), read(t, "../fixtures/register.json"))
	second := send(t.Context(), secondID, s.data)
	await(4)
	stop()
	select {
	case d := <-cancelled:
		if d.Status != 503 || d.Receipt != "" {
			t.Fatal("cancelled job committed")
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation blocked")
	}
	await(3)
	<-permit
	a, b, c, d := <-first, <-replay, <-conflict, <-second
	if a.Status != 201 || b.Status != 200 || a.Receipt != b.Receipt || c.Status != 409 || c.Receipt != "" || d.Status != 201 || d.Receipt == a.Receipt {
		t.Fatal("crossed grouped responses")
	}
	if r := <-send(t.Context(), secondID, s.data); r.Status != 200 || r.Receipt != d.Receipt {
		t.Fatal("lost committed receipt")
	}
}

func TestCommitGroupCannotExposePartialReply(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	bad := filepath.Join(t.TempDir(), "broken")
	line, _ := json.Marshal(map[string]any{"status": 201, "sequence": 1, "receipt": string(bytes.Repeat([]byte("a"), 64))})
	check(t, os.WriteFile(bad, []byte("#!/bin/sh\nprintf '%s\\n' '"+string(line)+"' '{}'\n"), 0700))
	w.python = bad
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	rows := []*delivery{{ctx: ctx, pin: s.pin, id: sampleID, body: s.data}, {ctx: ctx, pin: s.pin, id: uuid(4), body: s.data}}
	result := s.g.pool.execute(ctx, w, rows)
	for _, d := range result {
		if d.Status != 503 || d.Receipt != "" {
			t.Fatal("exposed unverified group")
		}
	}
	if len(result) != 2 || len(s.g.pool.idle) != 0 {
		t.Fatal("broken session retained")
	}
}

func TestCommitWorkerRetiresBeforeCrossingGroupBoundary(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	pool := &s.g.pool
	if !pool.warm(t.Context(), w, 1) {
		t.Fatal("warm")
	}
	retired := pool.idle[0]
	retired.sequence = workerLifetime - 1
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r := &delivery{ctx: ctx, pin: s.pin, id: sampleID, body: s.data}
	got := pool.execute(ctx, w, []*delivery{r, r})
	if len(got) != 2 || got[0].Status != 201 || got[1].Status != 200 || got[1].Receipt != got[0].Receipt || retired.cmd.ProcessState == nil {
		t.Fatal("group crossed the worker lifetime")
	}
}

func TestCommitQueueDeadlineIsDistinctFromWorkerExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := workerPool{busy: true}
		w := worker{groups: true}
		result := pool.submit(t.Context(), w, "unused", sampleID, nil)
		if result.Status != 503 || deliveryCause(result) != "queue_timeout" || len(pool.waiting) != 0 {
			t.Fatal("lost queued timeout", result)
		}
	})
}

func TestCommitQueueDoesNotSpendAnotherCallsLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := func(d time.Duration) *delivery {
			ctx, stop := context.WithTimeout(t.Context(), d)
			t.Cleanup(stop)
			return &delivery{ctx: ctx}
		}
		young, old := job(9*time.Second), job(50*time.Millisecond)
		for _, jobs := range [][]*delivery{{old, young}, {young, old}} {
			if commitPrefix(jobs) != 1 {
				t.Fatal("a short budget can cancel unrelated work")
			}
		}
		if commitPrefix([]*delivery{young, job(8100 * time.Millisecond), job(8 * time.Second)}) != 3 {
			t.Fatal("split comparable deadlines")
		}
	})
}

func TestCommitWorkerStallSeparatesQueueTimeouts(t *testing.T) {
	s := setup(t)
	w := s.g.backend
	w.groups = true
	pool := &s.g.pool
	if !pool.warm(t.Context(), w, 1) {
		t.Fatal("warm")
	}
	// Hold this worker at its write permit. Later callers spend their
	// entire shorter budgets in the queue and cannot consume an ID.
	permit := pool.writePermit()
	permit <- struct{}{}
	leader := make(chan decision, 1)
	active, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	go func() { leader <- pool.submit(active, w, s.pin, sampleID, s.data) }()
	for {
		pool.mu.Lock()
		busy := pool.busy && len(pool.idle) == 0 && len(pool.waiting) == 0
		pool.mu.Unlock()
		if busy {
			break
		}
		if active.Err() != nil {
			t.Fatal("worker never dispatched")
		}
		time.Sleep(time.Millisecond)
	}
	waiting := make(chan decision, maxWorkers-1)
	for range maxWorkers - 1 {
		go func() {
			ctx, stop := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer stop()
			waiting <- pool.submit(ctx, w, s.pin, sampleID, s.data)
		}()
	}
	for range maxWorkers - 1 {
		if r := <-waiting; r.Status != 503 || deliveryCause(r) != "queue_timeout" || r.Receipt != "" {
			t.Fatal("expected a queue timeout", r)
		}
	}
	if r := <-leader; r.Status != 503 || deliveryCause(r) != "worker_timeout" || r.Receipt != "" {
		t.Fatal("expected a worker timeout", r)
	}
	<-permit
	saved := pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	replayed := pool.submit(t.Context(), w, s.pin, sampleID, s.data)
	if saved.Status != 201 || replayed.Status != 200 || saved.Receipt != replayed.Receipt {
		t.Fatal("failed to recover after worker stall")
	}
}
