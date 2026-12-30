package main

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// One observer publishes a monotonic prefix. The producer may restart
// at byte zero, so this is an absolute position, never a pool of tokens.
type feedWindow struct {
	limit        int
	through      atomic.Int64
	changed      chan struct{}
	peak, stalls int
	longest      time.Duration
}

var errFeedStalled = errors.New("source waited 45s for checkpoint progress")

func newFeedWindow(raw string) (*feedWindow, error) {
	if raw == "" {
		return nil, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 4 || n > maxPending {
		return nil, errors.New("expected LOAD_MAX_AHEAD from 4 to 4096")
	}
	return &feedWindow{limit: n, changed: make(chan struct{}, 1)}, nil
}

func (w *feedWindow) grant(through int64) {
	if w == nil || through <= w.through.Load() {
		return
	}
	w.through.Store(through)
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

func (w *feedWindow) wait(ctx context.Context, line int) error {
	if w == nil {
		return ctx.Err()
	}
	var timer *time.Timer
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ahead := line - int(w.through.Load())
		if ahead <= w.limit {
			w.peak = max(w.peak, ahead)
			return nil
		}
		if timer == nil {
			w.stalls++
			start := time.Now()
			timer = time.NewTimer(45 * time.Second)
			defer func() {
				timer.Stop()
				w.longest = max(w.longest, time.Since(start))
			}()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return errFeedStalled
		case <-w.changed:
		}
	}
}

func TestFeedWindowStopsBeforeReadingAhead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, err := newFeedWindow("4")
		check(t, err)
		for n := 1; n <= 4; n++ {
			check(t, w.wait(t.Context(), n))
		}
		done := make(chan error, 1)
		go func() { done <- w.wait(t.Context(), 5) }()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("fifth line offered without a receipt")
		default:
		}
		time.Sleep(time.Second)
		w.grant(1)
		check(t, <-done)
		if w.peak != 4 || w.stalls != 1 || w.longest != time.Second {
			t.Fatal(w.peak, w.stalls, w.longest)
		}
		// Replay starts at line one and consumes no new credit for that prefix.
		for n := 1; n <= 5; n++ {
			check(t, w.wait(t.Context(), n))
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if !errors.Is(w.wait(ctx, 6), context.Canceled) {
			t.Fatal("ignored canceled producer")
		}
		then := time.Now()
		if !errors.Is(w.wait(t.Context(), 6), errFeedStalled) || time.Since(then) != 45*time.Second {
			t.Fatal("missing source deadline")
		}
	})
}

func TestFeedWindowUsesAbsolutePosition(t *testing.T) {
	for _, raw := range []string{"-1", "1", "3", "4097", "4.0"} {
		if _, err := newFeedWindow(raw); err == nil {
			t.Fatal("accepted", raw)
		}
	}
	w, err := newFeedWindow("8")
	check(t, err)
	w.grant(5)
	w.grant(9)
	check(t, w.wait(t.Context(), 17))
	if w.peak != 8 {
		t.Fatal("lost newer prefix")
	}
	unbounded, err := newFeedWindow("")
	check(t, err)
	check(t, unbounded.wait(t.Context(), 1000))
}
