package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"strconv"
	"time"
)

type sourcePlan struct {
	Window  int  `json:"window"`
	Peers   int  `json:"paced_peers"`
	Ceiling int  `json:"initial_ceiling"`
	Start   int  `json:"start_rate"`
	Split   bool `json:"independent"`
}

func sourceSettings(profile string, limit int) (sourcePlan, error) {
	var plan sourcePlan
	pressure := constrained(profile)
	source := pressure || partitioned(profile)
	for _, setting := range []struct {
		name                string
		value               *int
		fallback, low, high int
	}{
		{"LOAD_SOURCE_WINDOW", &plan.Window, 0, 1, limit},
		{"LOAD_SLOW_PEERS", &plan.Peers, participants, 1, participants},
		{"LOAD_SLOW_RATE", &plan.Ceiling, 1, 1, 40},
		{"LOAD_START_RATE", &plan.Start, 0, 1, 40},
	} {
		raw := os.Getenv(setting.name)
		if raw == "" {
			*setting.value = setting.fallback
			continue
		}
		n, err := strconv.Atoi(raw)
		allowed := pressure || (source && setting.name == "LOAD_SOURCE_WINDOW")
		if err != nil || n < setting.low || n > setting.high || !allowed {
			return sourcePlan{}, errors.New("invalid pressure setting: " + setting.name)
		}
		*setting.value = n
	}
	if plan.Start > plan.Ceiling {
		return sourcePlan{}, errors.New("start rate exceeds pressure ceiling")
	}
	if raw := os.Getenv("LOAD_SPLIT_SOURCES"); raw != "" {
		if !source || raw != "1" {
			return sourcePlan{}, errors.New("expected LOAD_SPLIT_SOURCES=1 in pressure or partition drill")
		}
		plan.Split = true
	}
	if !pressure {
		return sourcePlan{Window: plan.Window, Split: plan.Split}, nil
	}
	return plan, nil
}

// Only the synthetic source knows the input file. Index its line boundaries
// before the clock starts, without retaining the review bodies in memory.
func sourceOffsets(src *bufio.Reader, count int) ([]int64, error) {
	offsets := make([]int64, count+1)
	for i := range count {
		line, err := src.ReadSlice('\n')
		if err != nil || len(line) < 2 || len(line) > maxBody+1 {
			return nil, errors.New("invalid source record")
		}
		offsets[i+1] = offsets[i] + int64(len(line))
	}
	if _, err := src.Peek(1); err != io.EOF {
		return nil, errors.New("unexpected source suffix")
	}
	return offsets, nil
}

// One cursor per identity. A full queue stalls only its own cursor. Every
// review retains its original global schedule, including the blocked ones.
func independentArrivals(ctx context.Context, input io.ReaderAt, offsets []int64, start time.Time, rate int, dispatch []time.Duration, jobs []chan submission) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	done := make(chan struct{}, len(jobs))
	for peer, ch := range jobs {
		go func() {
			defer func() { close(ch); done <- struct{}{} }()
			for i := peer; i < len(dispatch); i += len(jobs) {
				due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
				if err := waitUntil(ctx, due); err != nil {
					return
				}
				data := make([]byte, offsets[i+1]-offsets[i]-1)
				if _, err := input.ReadAt(data, offsets[i]); err != nil {
					cancel(err)
					return
				}
				select {
				case ch <- submission{i, data, due}:
					dispatch[i] = time.Since(due)
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	for range jobs {
		<-done
	}
	return context.Cause(ctx)
}

func (s sourcePlan) cohorts(p stage, latency []time.Duration) map[string]any {
	var paced, other []time.Duration
	var n, m int
	restore := time.Duration(p.seconds-30) * time.Second
	for i, v := range latency {
		before := time.Duration(i)*time.Second/time.Duration(p.rate)+v < restore
		if i%participants < s.Peers {
			if before {
				n++
			}
			paced = append(paced, v)
		} else {
			if before {
				m++
			}
			other = append(other, v)
		}
	}
	out := map[string]any{"settings": s, "paced_count": len(paced), "paced_p99_ms": percentile(paced, .99)}
	out["paced_before_restore"] = n
	// Before the restart each paced sender can start at most ceiling
	// attempts per second. Even with instant success, one of the first
	// capacity+1 paced arrivals must still be waiting. Allow the entire
	// slowest 1% to miss that bound, including work due after recovery.
	floor := func(population int) float64 {
		k := (p.seconds-30)*s.Ceiling*s.Peers + population/100
		if k >= len(paced) {
			return 0
		}
		index := k/s.Peers*participants + k%s.Peers
		due := time.Duration(index) * time.Second / time.Duration(p.rate)
		return math.Round(float64(max(0, restore-due))/1e4) / 100
	}
	out["floor_p99_ms"] = floor(len(latency))
	out["paced_floor_p99_ms"] = floor(len(paced))
	if len(other) > 0 {
		out["other_before_restore"] = m
		out["other_count"] = len(other)
		out["other_p99_ms"] = percentile(other, .99)
	}
	return out
}
