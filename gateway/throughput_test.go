package main

import (
	"math/rand/v2"
	"testing"
	"time"
)

func TestFlowCountsCompletionTimeAndDrain(t *testing.T) {
	// Four arrivals per two seconds. A reply at exactly five seconds
	// belongs to the next interval. Replies need not follow source order.
	sec := time.Second
	group := deliveryFlow(2, []time.Duration{0, 0, 4 * sec, 0}, []time.Duration{0, 0, 4 * sec, 0}, []time.Duration{12 * sec, sec, 4 * sec, 0})
	want := []flowWindow{
		{Due: 4, Dispatched: 3, AtSource: 1, OldestSourceMS: 4000, Durable: 3, Confirmed: 2, Outstanding: 2},
		{Dispatched: 1, Durable: 1, Confirmed: 1, Outstanding: 1},
		{Confirmed: 1},
	}
	if len(group) != len(want) {
		t.Fatal(group)
	}
	for i, w := range want {
		if group[i] != w {
			t.Fatalf("interval %d got %+v want %+v", i, group[i], w)
		}
	}
}

func TestFlowCountsBlockedSourceAcrossDrain(t *testing.T) {
	// A single stalled identity can keep falling behind while others
	// dispatch immediately. One other review arrives on the boundary.
	lag := []time.Duration{0, 11 * time.Second, 0, 0, 0, 6 * time.Second}
	got := deliveryFlow(1, lag, lag, lag)
	want := []flowWindow{
		{Due: 5, Dispatched: 4, AtSource: 1, OldestSourceMS: 4000, Durable: 4, Confirmed: 4, Outstanding: 1},
		{Due: 1, AtSource: 2, OldestSourceMS: 9000, Outstanding: 2},
		{Dispatched: 2, Durable: 2, Confirmed: 2},
	}
	if len(got) != len(want) {
		t.Fatal(got)
	}
	for i, w := range want {
		if got[i] != w {
			t.Fatalf("interval %d got %+v want %+v", i, got[i], w)
		}
	}
}

func TestBacklogFloorRespectsPercentileRank(t *testing.T) {
	for _, tc := range []struct {
		count, peak, rate int
		floor             float64
	}{
		{7200, 2939, 48, 59708.33},
		{100, 2, 1, 0},
		{99, 2, 1, 1000},
		{200, 4, 2, 500},
		{200, 0, 2, 0},
	} {
		if got := backlogFloor(tc.count, tc.peak, tc.rate); got != tc.floor {
			t.Fatalf("case %+v got %v", tc, got)
		}
	}
	// Check schedules with arbitrary overtaking and a partial last second.
	rng := rand.New(rand.NewPCG(11, 73))
	for n := 1; n <= 500; n++ {
		p := stage{"pressure", 12, 1 + rng.IntN(80)}
		latencies := make([]time.Duration, min(n, p.seconds*p.rate))
		for i := range latencies {
			latencies[i] = time.Duration(rng.IntN(9_000)) * time.Millisecond
		}
		m := backlogReport(p, 16, nil, make([]time.Duration, len(latencies)), latencies)
		if m["floor_p99_ms"].(float64) > percentile(latencies, .99) {
			t.Fatal(m)
		}
	}
}

func TestCheckpointFlowSeparatesDriverWaitFromCreditAndObservation(t *testing.T) {
	// The first sender waits directly for credit. The next line is late
	// before the driver even asks for credit. Another sender overtakes both.
	sec := time.Second
	clocks := []deliveryClock{
		{offer: sourceOffer{credit: 5 * sec, start: 5 * sec}, reply: 7 * sec},
		{offer: sourceOffer{behind: 5 * sec, start: 5 * sec}, reply: 7 * sec},
		{offer: sourceOffer{}, reply: sec},
	}
	windows := checkpointFlow(1, clocks, []time.Duration{11 * sec, 10 * sec, 2 * sec})
	want := []sourceWindow{
		{Due: 3, Offered: 1, Replies: 1, Confirmed: 1, Unreached: 1, Waiting: 1, OldestMS: 5000},
		{Offered: 2, Replies: 2, AwaitingCheckpoint: 2},
		{Confirmed: 2},
	}
	if len(windows) != len(want) {
		t.Fatal(windows)
	}
	for i, w := range windows {
		if w != want[i] {
			t.Fatalf("interval %d got %+v want %+v", i, w, want[i])
		}
	}
}

// Cross-check the counters against individual lines with unrelated stalls.
// A receipt can arrive long before a checkpoint advances past a gap.
func TestCheckpointFlowConservesScheduledWork(t *testing.T) {
	const rate = 17
	rng := rand.New(rand.NewPCG(7, 19))
	pause := func() time.Duration { return time.Duration(rng.IntN(120)) * 100 * time.Millisecond }
	clocks := make([]deliveryClock, 501)
	complete := make([]time.Duration, len(clocks))
	for i := range clocks {
		o := sourceOffer{behind: pause(), credit: pause()}
		o.start = o.behind + o.credit + pause()
		clocks[i] = deliveryClock{offer: o, reply: o.start + pause()}
		complete[i] = clocks[i].reply + pause()
	}
	var n int
	for k, w := range checkpointFlow(rate, clocks, complete) {
		n += w.Confirmed
		end := time.Duration(k+1) * 5 * time.Second
		var want sourceWindow
		for i, c := range clocks {
			age := end - time.Duration(i)*time.Second/rate
			switch {
			case age <= 0 || age > complete[i]:
				continue
			case age <= c.offer.behind:
				want.Unreached++
			case age <= c.offer.behind+c.offer.credit:
				want.Waiting++
			case age <= c.offer.start:
				want.Reading++
			case age <= c.reply:
				want.AwaitingReply++
			default:
				want.AwaitingCheckpoint++
			}
			if age <= c.offer.start {
				want.OldestMS = max(want.OldestMS, age.Milliseconds())
			}
		}
		w.Due, w.Offered, w.Replies, w.Confirmed = 0, 0, 0, 0
		if w != want {
			t.Fatalf("interval %d got %+v want %+v", k, w, want)
		}
	}
	if n != len(complete) {
		t.Fatal("lost confirmations during recovery", n)
	}
}
