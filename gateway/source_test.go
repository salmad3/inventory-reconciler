package main

import (
	"bufio"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestSourceIsolationKeepsDeadlinesAndBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := strings.NewReader("one\ntwo\nthree\nfour\n")
		lengths, err := sourceOffsets(bufio.NewReader(input), 4)
		check(t, err)
		jobs := []chan submission{make(chan submission), make(chan submission, 2)}
		dispatch := make([]time.Duration, 4)
		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- independentArrivals(t.Context(), input, lengths, start, 2, dispatch, jobs) }()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if len(jobs[1]) != 2 {
			t.Fatal("slow producer stalled healthy source")
		}
		for _, i := range []int{1, 3, 0, 2} {
			job := <-jobs[i%2]
			if job.index != i || string(job.raw) != []string{"one", "two", "three", "four"}[i] || job.when != start.Add(time.Duration(i)*time.Second/2) {
				t.Fatal("changed assignment", i, job)
			}
		}
		check(t, <-done)
		if dispatch[0] != 2*time.Second || dispatch[2] != time.Second || dispatch[1] != 0 || dispatch[3] != 0 {
			t.Fatal("clock reset", dispatch)
		}
	})
}

func TestSourceCancellationAndIncompleteInput(t *testing.T) {
	for _, text := range []string{"missing", "\n", "one\ntwo\n"} {
		if _, err := sourceOffsets(bufio.NewReader(strings.NewReader(text)), 1); err == nil {
			t.Fatal("invalid source accepted")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	jobs := []chan submission{make(chan submission)}
	if err := independentArrivals(ctx, strings.NewReader("one\n"), []int64{0, 4}, time.Now(), 2, make([]time.Duration, 1), jobs); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, ok := <-jobs[0]; ok {
		t.Fatal("leaked producer")
	}
}

func TestSourcePressureConfigurations(t *testing.T) {
	for _, env := range []string{"LOAD_SOURCE_WINDOW", "LOAD_SLOW_PEERS", "LOAD_SLOW_RATE", "LOAD_START_RATE", "LOAD_SPLIT_SOURCES"} {
		t.Setenv(env, "-1")
		if _, err := sourceSettings("pressure", 16); err == nil {
			t.Fatal(env)
		}
		t.Setenv(env, "")
	}
	t.Setenv("LOAD_SLOW_RATE", "4")
	t.Setenv("LOAD_START_RATE", "5")
	if _, err := sourceSettings("pressure", 16); err == nil {
		t.Fatal("exceeded cap")
	}
	t.Setenv("LOAD_START_RATE", "1")
	t.Setenv("LOAD_SLOW_PEERS", "1")
	t.Setenv("LOAD_SPLIT_SOURCES", "1")
	t.Setenv("LOAD_SOURCE_WINDOW", "4")
	plan, err := sourceSettings("pressure", 16)
	check(t, err)
	if plan.Peers != 1 || plan.Ceiling != 4 || plan.Start != 1 || plan.Window != 4 || !plan.Split {
		t.Fatal(plan)
	}
	if _, err = sourceSettings("paired", 16); err == nil {
		t.Fatal("pressure settings leaked into control")
	}
}

func TestSourcePartitionSettings(t *testing.T) {
	for _, key := range []string{"LOAD_SLOW_PEERS", "LOAD_START_RATE", "LOAD_SLOW_RATE", "LOAD_SOURCE_WINDOW", "LOAD_SPLIT_SOURCES"} {
		t.Setenv(key, "")
	}
	plan, err := sourceSettings("cutover", 16)
	check(t, err)
	if plan != (sourcePlan{}) {
		t.Fatal(plan)
	}
	t.Setenv("LOAD_SPLIT_SOURCES", "1")
	t.Setenv("LOAD_SOURCE_WINDOW", "4")
	for _, profile := range []string{"outage", "outage-cutover", "partition", "cutover"} {
		plan, err := sourceSettings(profile, 16)
		check(t, err)
		if plan != (sourcePlan{Window: 4, Split: true}) {
			t.Fatal(plan)
		}
	}
	for _, profile := range []string{"paired", "outbox", "durable-faults"} {
		if _, err := sourceSettings(profile, 16); err == nil {
			t.Fatal(profile)
		}
	}
	for _, key := range []string{"LOAD_SLOW_PEERS", "LOAD_START_RATE", "LOAD_SLOW_RATE"} {
		t.Setenv(key, "1")
		if _, err := sourceSettings("cutover", 16); err == nil {
			t.Fatal(key)
		}
		t.Setenv(key, "")
	}
	t.Setenv("LOAD_SOURCE_WINDOW", "17")
	if _, err := sourceSettings("cutover", 16); err == nil {
		t.Fatal("accepted oversized window")
	}
}

func TestSourceCohortsCountBeforeRecovery(t *testing.T) {
	s := sourcePlan{Peers: 1, Ceiling: 1}
	latency := make([]time.Duration, participants*2)
	latency[0] = time.Second
	latency[participants] = time.Second
	// One completion exactly at restart belongs to recovery.
	r := s.cohorts(stage{"pressure", 32, participants}, latency)
	if r["paced_before_restore"] != 1 || r["other_before_restore"] != 30 || r["other_count"] != 30 || r["paced_count"] != 2 || r["paced_p99_ms"] != 1000.0 {
		t.Fatal(r)
	}
}

func TestSourceRateFloorIncludesEveryScheduledArrival(t *testing.T) {
	for _, tc := range []struct {
		seconds, rate, peers, ceiling int
		all, subset                   float64
	}{
		{150, 48, 16, 1, 78500, 78500},
		{150, 48, 16, 4, 0, 0},
		{60, 48, 16, 1, 19416.67, 19416.67},
		{60, 48, 1, 1, 10666.67, 19666.67},
		{60, 48, 1, 4, 0, 0},
	} {
		p := stage{"pressure", tc.seconds, tc.rate}
		r := sourcePlan{Peers: tc.peers, Ceiling: tc.ceiling}.cohorts(p, make([]time.Duration, tc.seconds*tc.rate))
		if r["floor_p99_ms"] != tc.all || r["paced_floor_p99_ms"] != tc.subset {
			t.Fatal(tc, r)
		}
	}
}

func TestSourceWindowBatchesOverdueRowsWithoutMovingArrival(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, err := groupedBox(t, "source-clock").producerWindow(4)
		check(t, err)
		original := time.Now().Add(-5 * time.Second)
		ch := make(chan submission)
		go func() {
			defer close(ch)
			ch <- submission{0, []byte("first"), original}
			time.Sleep(80 * time.Millisecond)
			ch <- submission{1, []byte("second"), original}
		}()
		durations := make([]time.Duration, 2)
		s := new(loadSender)
		check(t, produce(t.Context(), b, 4, 100*time.Millisecond, ch, durations, s))
		if len(s.writes) != 1 || durations[0] != 5080*time.Millisecond || durations[1] != durations[0] {
			t.Fatal("wrong commit grouping or arrival clock", len(s.writes), durations)
		}
	})
}
