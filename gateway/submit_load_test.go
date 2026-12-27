package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestSubmitWindowSettings(t *testing.T) {
	for _, tc := range []struct {
		profile, raw string
		want         int
		valid        bool
	}{
		{"faults", "", 0, true}, {"faults", "1", 1, true}, {"faults", "2", 2, true},
		{"faults", "0", 0, false}, {"faults", "3", 0, false}, {"faults", "x", 0, false}, {"smoke", "1", 0, false},
	} {
		n, err := submitWindow(tc.profile, tc.raw)
		if n != tc.want || (err == nil) != tc.valid {
			t.Fatalf("setting %v: %d %v", tc, n, err)
		}
	}
}

func TestSubmitWindowChargesSourceWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		time.Sleep(15 * time.Second)
		var s deliverySample
		s.scheduled(t.Context(), start, func(ctx context.Context) {
			end, ok := ctx.Deadline()
			if !ok || time.Until(end) != 25*time.Second {
				t.Fatal("deadline restarted")
			}
			<-ctx.Done()
		})
		if s.lag != 15*time.Second || s.elapsed != 40*time.Second {
			t.Fatal("source wait missing")
		}
		var late deliverySample
		late.scheduled(t.Context(), start, func(context.Context) { t.Fatal("late dispatch") })
		if late.lag != 40*time.Second || late.elapsed != late.lag || late.shed || len(late.responses) != 0 {
			t.Fatal("expired at source")
		}
	})
}

func TestLoadStartClock(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		raw   string
		valid bool
	}{
		{"", true},
		{"now", false},
		{now.Add(-time.Second).Format(time.RFC3339), false},
		{now.Format(time.RFC3339), false},
		{now.Add(5 * time.Minute).Format(time.RFC3339), true},
		{now.Add(5*time.Minute + time.Second).Format(time.RFC3339), false},
	} {
		_, err := requestedStart(now, tc.raw)
		if (err == nil) != tc.valid {
			t.Fatalf("start %q: %v", tc.raw, err)
		}
	}
}

func requestedStart(now time.Time, raw string) (time.Time, error) {
	if raw == "" {
		return now, nil
	}
	at, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || !at.After(now) || at.Sub(now) > 5*time.Minute {
		return time.Time{}, errors.New("LOAD_START_AT must be a future RFC3339 timestamp within five minutes")
	}
	// Keep the local monotonic component once the wall clocks agree.
	return now.Add(at.Sub(now)), nil
}

func loadStart(t *testing.T) time.Time {
	t.Helper()
	start, err := requestedStart(time.Now(), os.Getenv("LOAD_START_AT"))
	check(t, err)
	check(t, waitUntil(t.Context(), start))
	return start
}

func submitWindow(profile, raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	if profile == "faults" {
		switch raw {
		case "1":
			return 1, nil
		case "2":
			return 2, nil
		}
	}
	return 0, errors.New("expected LOAD_SUBMIT_WINDOW=1 or 2 with faults")
}

func (s *deliverySample) scheduled(ctx context.Context, due time.Time, send func(context.Context)) {
	s.lag = time.Since(due)
	budget, cancel := context.WithDeadline(ctx, due.Add(submitBudget))
	defer cancel()
	if budget.Err() == nil {
		send(budget)
	}
	s.elapsed = time.Since(due)
}

// A retained file supplies one or two independent cursors per certificate.
// Each cursor holds at most one active call and never restarts the clock.
func (d *service) windowed(t *testing.T, clients []*http.Transport, input io.ReaderAt, offsets []int64, samples []deliverySample, window int, start time.Time) int {
	t.Helper()
	lanes := len(clients) * window
	var tasks sync.WaitGroup
	var active, peak int
	var mu sync.Mutex
	ctx, cancel := context.WithCancel(t.Context())
	defer func() {
		cancel()
		tasks.Wait()
	}()
	base := "https://" + d.addr
	rate := schedule("faults")[0].rate
	for lane := range lanes {
		tasks.Go(func() {
			client := clients[lane%len(clients)]
			for i := lane; i < len(samples); i += lanes {
				due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
				if waitUntil(ctx, due) != nil {
					return
				}
				data := make([]byte, offsets[i+1]-offsets[i]-1)
				if _, err := input.ReadAt(data, offsets[i]); err != nil {
					t.Error(err)
					cancel()
					return
				}
				samples[i].scheduled(ctx, due, func(budget context.Context) {
					mu.Lock()
					active++
					peak = max(peak, active)
					mu.Unlock()
					samples[i].send(budget, client, base, i+1, data, true, true)
					mu.Lock()
					active--
					mu.Unlock()
				})
			}
		})
	}
	// A stalled source must not delay the restart or the competing writer.
	for second := range len(samples) / rate {
		check(t, waitUntil(ctx, start.Add(time.Duration(second)*time.Second)))
		stage, tick := faultStage(second)
		d.fault(t, stage, tick)
	}
	tasks.Wait()
	return peak
}
