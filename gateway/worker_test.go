package main

import (
	"context"
	"syscall"
	"testing"
	"time"
)

func TestCanceledWorkerCannotAnswerNextRequest(t *testing.T) {
	s := setup(t)
	pool := &s.g.pool
	call := func(ctx context.Context, data []byte) decision {
		return pool.submit(ctx, s.g.backend, s.pin, sampleID, data)
	}
	first := call(t.Context(), s.data)
	if first.Status != 201 || len(pool.idle) != 1 {
		t.Fatal("first submission failed")
	}
	// Stall only the disposable child, then withdraw the caller's deadline.
	child := pool.idle[0].cmd.Process
	check(t, child.Signal(syscall.SIGSTOP))
	limited, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if r := call(limited, make([]byte, maxBody)); r.Status != 503 || len(pool.idle) != 0 {
		t.Fatal("canceled session reused")
	}
	if r := call(t.Context(), s.data); r.Status != 200 || r.Receipt != first.Receipt {
		t.Fatal("retry did not recover original receipt")
	}
	if r := call(t.Context(), append(s.data, ' ')); r.Status != 409 || r.Receipt != "" {
		t.Fatal("reply crossed frame boundary")
	}
}

func TestWriterWaitDoesNotBlockReceiptLookup(t *testing.T) {
	s := setup(t)
	pool := &s.g.pool
	permit := pool.writePermit()
	permit <- struct{}{}
	deadline, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
	defer cancel()
	if r := pool.submit(deadline, s.g.backend, s.pin, sampleID, s.data); r.Status != 503 {
		t.Fatal("committed while permit withheld")
	}
	<-permit
	saved := pool.submit(t.Context(), s.g.backend, s.pin, sampleID, s.data)
	if saved.Status != 201 {
		t.Fatal("canceled request consumed ID")
	}
	permit <- struct{}{}
	defer func() { <-permit }()
	short, finish := context.WithTimeout(t.Context(), time.Second)
	defer finish()
	replay := pool.submit(short, s.g.backend, s.pin, sampleID, s.data)
	if replay.Status != 200 || replay.Receipt != saved.Receipt {
		t.Fatal("replay waited on writer")
	}
}

func TestWorkerRotationAndShutdown(t *testing.T) {
	s := setup(t)
	pool := &s.g.pool
	for n := 0; n < workerLifetime; n++ {
		r := pool.submit(t.Context(), s.g.backend, s.pin, sampleID, []byte("{"))
		if r.Status != 422 {
			t.Fatal("malformed message contaminated worker", n)
		}
	}
	if len(pool.idle) != 0 {
		t.Fatal("session retirement skipped")
	}
	if r := pool.submit(t.Context(), s.g.backend, s.pin, sampleID, s.data); r.Status != 201 {
		t.Fatal("new session unavailable")
	}
	pool.close()
	if r := pool.submit(t.Context(), s.g.backend, s.pin, sampleID, s.data); r.Status != 503 {
		t.Fatal("lease after close")
	}
}

func TestWarmWorkersAreReadyBeforeUse(t *testing.T) {
	s := setup(t)
	pool := &s.g.pool
	if pool.warm(t.Context(), s.g.backend, maxWorkers+1) {
		t.Fatal("unbounded startup")
	}
	if !pool.warm(t.Context(), s.g.backend, 3) || len(pool.idle) != 3 {
		t.Fatal("missing warm workers")
	}
	for range 3 {
		res := pool.submit(t.Context(), s.g.backend, s.pin, sampleID, s.data)
		if (res.Status != 201 && res.Status != 200) || len(pool.idle) != 3 {
			t.Fatal("worker framing error")
		}
	}
	pool.close()
	if pool.warm(t.Context(), s.g.backend, 1) {
		t.Fatal("warm after close")
	}
}

func TestWarmRejectsWrongStore(t *testing.T) {
	s := setup(t)
	put(t, s.state+"/claims.key", []byte("00"))
	if s.g.pool.warm(t.Context(), s.g.backend, 2) || len(s.g.pool.idle) != 0 {
		t.Fatal("published incomplete workers")
	}
}

func (pool *workerPool) submit(parent context.Context, w worker, pin, id string, data []byte) decision {
	return pool.dispatch(parent, w, pin, id, data, permit{})
}
