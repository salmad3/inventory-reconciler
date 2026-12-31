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

func TestCapacityTimeoutRequiresProducerEvidence(t *testing.T) {
	if !capacityTimeout(errors.Join(errors.New("producer"), errFeedStalled)) {
		t.Fatal("missed stalled feed")
	}
	for _, err := range []error{nil, context.Canceled, context.DeadlineExceeded, errors.New(errFeedStalled.Error())} {
		if capacityTimeout(err) {
			t.Fatal("misclassified timeout", err)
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

func TestCheckpointProducerLimits(t *testing.T) {
	for _, tc := range []struct {
		window, rate                string
		ahead, wantWindow, wantRate int
	}{
		{"", "", 0, 4, 40}, {"8", "8", 12, 8, 8}, {"4", "1", 4, 4, 1}, {"1", "40", 0, 1, 40},
		{"8", "", 4, 0, 0}, {"0", "", 12, 0, 0}, {"9", "", 12, 0, 0}, {"bad", "", 12, 0, 0},
		{"", "0", 0, 0, 0}, {"", "41", 0, 0, 0}, {"", "bad", 0, 0, 0},
	} {
		window, rate, err := checkpointLimits(tc.window, tc.rate, tc.ahead)
		if (err != nil) != (tc.wantWindow == 0) || err == nil && (window != tc.wantWindow || rate != tc.wantRate) {
			t.Fatal(tc, window, rate, err)
		}
	}
}

func TestProducerDelayPreservesPriorWork(t *testing.T) {
	start := time.Now()
	var o sourceOffer
	o.record(start, start.Add(7*time.Second), start.Add(8*time.Second), start.Add(9*time.Second), start.Add(10*time.Second))
	o.record(start, start.Add(12*time.Second), start.Add(13*time.Second), start.Add(14*time.Second), start.Add(15*time.Second))
	if o.start != 9*time.Second || o.behind != 7*time.Second || o.end != 10*time.Second {
		t.Fatal(o)
	}
	clock, err := o.delivery(entry{FinalAttemptUS: 1000, Created: start.Add(11 * time.Second).UnixMilli(), ReceivedAt: start.Add(13 * time.Second).UnixMicro()}, 14*time.Second)
	if err != nil || clock.offer.behind != 7*time.Second || clock.offer.credit != time.Second {
		t.Fatal(err, clock)
	}
	if o.behind > o.start {
		t.Fatal("overlapping waits")
	}
}

func checkpointLimits(window, rate string, ahead int) (int, int, error) {
	if window == "" {
		window = "4"
	}
	if rate == "" {
		rate = "40"
	}
	n, err := strconv.Atoi(window)
	if err != nil || n < 1 || n > groupSize || ahead > 0 && n > ahead {
		return 0, 0, errors.New("LOAD_INGEST_WINDOW must be 1 to 8 and within LOAD_MAX_AHEAD")
	}
	hz, err := strconv.Atoi(rate)
	if err != nil || hz < 1 || hz > 40 {
		return 0, 0, errors.New("LOAD_SENDER_RATE must be 1 to 40")
	}
	return n, hz, nil
}

// Credit for line n depends on the observed prefix through n-limit on
// this source. The driver may still be handling a previous line when
// credit arrives. Use the original schedule even after a producer restart.
func (p *checkpointTrace) windowDelay(n int, offer sourceOffer) (time.Duration, error) {
	if p.feed == nil || n < p.feed.limit {
		return 0, nil
	}
	prev := n - p.feed.limit
	blocked := max(0, p.complete[prev]-p.due(n).Sub(p.due(prev)))
	if blocked > offer.behind+offer.credit {
		return 0, errors.New("line granted before its required checkpoint")
	}
	return blocked, nil
}

func TestCheckpointEligibilityIncludesTimeBeforeReachingLine(t *testing.T) {
	// At 3 lines/s for this source the first 8 arrivals span a fractional
	// number of seconds. Use the actual schedule for each line.
	p := checkpointTrace{started: time.Now(), peer: 7, rate: 48, feed: &feedWindow{limit: 8}, complete: make([]time.Duration, 10)}
	due := p.due(8)
	p.complete[0] = due.Sub(p.due(0)) + 10*time.Second
	var offer sourceOffer
	offer.record(due, due.Add(9*time.Second), due.Add(11*time.Second), due.Add(12*time.Second), due.Add(13*time.Second))
	for _, tc := range []struct {
		line int
		want time.Duration
	}{{7, 0}, {8, 10 * time.Second}, {9, 0}} {
		blocked, err := p.windowDelay(tc.line, offer)
		if err != nil || blocked != tc.want {
			t.Fatal(tc, blocked, err)
		}
	}
	// The read began after the checkpoint, but the grant allegedly came
	// before it. A later handoff cannot make that observation consistent.
	p.complete[0] += 1500 * time.Millisecond
	if _, err := p.windowDelay(8, offer); err == nil {
		t.Fatal("accepted credit before a verified checkpoint")
	}
	p.feed = nil
	if delay, err := p.windowDelay(8, offer); delay != 0 || err != nil {
		t.Fatal(delay, err)
	}
}
