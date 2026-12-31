package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"
)

// Keep all phases aligned by ID until after selecting the slowest 1%.
// Waiting includes unsuccessful attempts, pacing and work ahead in the queue.
func slowest(replies []time.Duration) []int {
	order := make([]int, len(replies))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(i, j int) int { return cmp.Compare(replies[j], replies[i]) })
	return order[:(len(order)+99)/100]
}

func tailBreakdown(dispatch, durable, replies, final []time.Duration, retried []bool) map[string]any {
	tail := slowest(replies)
	var sent, queue, processing, tries, overlap int
	var totals [4]time.Duration
	for _, i := range tail {
		if retried[i] {
			tries++
		}
		wait := replies[i] - durable[i] - final[i]
		// The consumer can acquire the queue after unlock but before the
		// producer is scheduled to read its clock. Preserve that uncertainty.
		if wait < 0 {
			overlap++
		}
		phases := [4]time.Duration{dispatch[i], durable[i] - dispatch[i], wait, final[i]}
		for j, v := range phases {
			totals[j] += v
		}
		switch {
		case phases[2] > replies[i]/2:
			queue++
		case phases[3] > replies[i]/2:
			processing++
		case durable[i] > replies[i]/2:
			sent++
		}
	}
	mean := func(i int) float64 { return math.Round(float64(totals[i])/float64(len(tail))/1e4) / 100 }
	return map[string]any{"count": len(tail), "retried": tries, "overlap": overlap,
		"dispatch_mean_ms": mean(0), "enqueue_after_dispatch_mean_ms": mean(1), "post_enqueue_mean_ms": mean(2), "final_attempt_mean_ms": mean(3),
		"mostly_enqueue": sent, "mostly_waiting": queue, "mostly_final_attempt": processing}
}

// Count each producer commit once, by completion time. Exclude group dwell.
// This spans acquiring the queue lock, verifying the batch and syncing it.
func enqueueWindows(senders []*loadSender, start time.Time) map[int64]map[string]any {
	windows := make(map[int64][]time.Duration)
	for _, s := range senders {
		for _, op := range s.writes {
			bucket := (op.End - start.UnixMicro()) / 5_000_000 * 5
			windows[bucket] = append(windows[bucket], time.Duration(op.Elapsed)*time.Microsecond)
		}
	}
	stats := make(map[int64]map[string]any)
	for bucket, ds := range windows {
		stats[bucket] = map[string]any{"count": len(ds), "p99_ms": percentile(ds, .99), "max_ms": slices.Max(ds).Milliseconds()}
	}
	return stats
}

// Split completed operations across five-second wall-clock windows. A
// killed process can leave an unfinished operation with no sample.
func phaseSummary(t *testing.T, senders []*loadSender, start time.Time, seconds int) map[string]any {
	t.Helper()
	res := map[string]any{}
	outcomes := map[string]int{}
	after503 := map[string]int{}
	bins := map[int64]map[string]int{}
	byPhase := map[string][]time.Duration{}
	busy := map[string][]int64{}
	for _, s := range senders {
		for line := range bytes.Lines(s.timings.Bytes()) {
			if !bytes.HasSuffix(line, []byte{'\n'}) {
				continue
			}
			var point senderSample
			check(t, json.Unmarshal(line, &point))
			switch point.Phase {
			case "scan", "persist", "read", "pace", "poll":
			case "post":
				if point.After503 != "" {
					if point.Outcome == "confirmed" {
						if point.After503 != "created" && point.After503 != "replayed" {
							t.Fatal("inconsistent receipt after 503")
						}
					} else if point.After503 != point.Outcome {
						t.Fatal("inconsistent failure after 503")
					}
					after503[point.After503]++
				}
				switch point.Outcome {
				case "confirmed", "unavailable", "overload", "unconfirmed", "other":
					outcomes[point.Outcome]++
					slot := max(int64(0), point.End-start.UnixMicro()) / 5_000_000 * 5
					if bins[slot] == nil {
						bins[slot] = map[string]int{}
					}
					bins[slot][point.Outcome]++
				default:
					t.Fatal("invalid post outcome")
				}
			default:
				t.Fatal("unknown timing phase")
			}
			if point.Elapsed < 0 {
				t.Fatal("invalid timing")
			}
			phase := point.Phase
			byPhase[phase] = append(byPhase[phase], time.Duration(point.Elapsed)*time.Microsecond)
			if busy[phase] == nil {
				busy[phase] = make([]int64, (seconds+4)/5)
			}
			end := point.End - start.UnixMicro()
			begin := max(int64(0), end-point.Elapsed)
			for bucket := begin / 5000000; bucket < int64(len(busy[phase])) && begin < end; bucket++ {
				until := min(end, (bucket+1)*5000000)
				busy[phase][bucket] += until - begin
				begin = until
			}
		}
	}
	if len(byPhase) != 6 {
		t.Fatal("missing sender telemetry")
	}
	for phase, ds := range byPhase {
		utilization := make([]float64, len(busy[phase]))
		for i, us := range busy[phase] {
			utilization[i] = math.Round(float64(us)*1e4/(5e6*float64(len(senders)))) / 100
		}
		res[phase] = map[string]any{"count": len(ds), "p99_ms": percentile(ds, .99), "max_ms": slices.Max(ds).Milliseconds(), "percent_5s": utilization}
	}
	res["post"].(map[string]any)["outcomes"] = outcomes
	res["post"].(map[string]any)["after_503"] = after503
	res["post"].(map[string]any)["outcomes_5s"] = bins
	return res
}

func TestEnqueueWindowsCountCommitsAndExcludeDwell(t *testing.T) {
	s := &loadSender{writes: []phaseSample{
		{"enqueue", 6_000_000, 1_500_000}, {"enqueue", 5_999_999, 100_000}, {"enqueue", 9_000_000, 20_000},
	}}
	w := enqueueWindows([]*loadSender{s}, time.Unix(1, 0))
	if len(w) != 2 || w[0]["count"] != 1 || w[0]["max_ms"] != int64(100) || w[5]["count"] != 2 || w[5]["p99_ms"] != float64(1500) {
		t.Fatal(w)
	}
}

func TestSenderTimingsCrossWindowEdges(t *testing.T) {
	s := new(loadSender)
	enc := json.NewEncoder(&s.timings)
	for _, phase := range []string{"scan", "read", "persist", "poll", "pace"} {
		check(t, enc.Encode(phaseSample{phase, 100, 10}))
	}
	check(t, enc.Encode(senderSample{phaseSample{"post", 6_000_000, 1_500_000}, "unconfirmed", ""}))
	s.timings.WriteString("{\"phase\":")
	got := phaseSummary(t, []*loadSender{s}, time.Unix(0, 0), 10)
	post := got["post"].(map[string]any)
	if !slices.Equal(post["percent_5s"].([]float64), []float64{10, 20}) || post["count"] != 1 || post["outcomes"].(map[string]int)["unconfirmed"] != 1 {
		t.Fatal(post)
	}
}

func TestPercentilePreservesReviewOrder(t *testing.T) {
	values := []time.Duration{5 * time.Millisecond, time.Millisecond, 3 * time.Millisecond}
	before := slices.Clone(values)
	if percentile(values[:2], .5) != 1 || percentile(values, .99) != 5 || !slices.Equal(values, before) {
		t.Fatal("window percentiles must keep review indices intact")
	}
}

func TestTailUsesMatchedSamples(t *testing.T) {
	d := []time.Duration{time.Millisecond, 2 * time.Millisecond}
	a := []time.Duration{9 * time.Millisecond, 5 * time.Millisecond}
	r := []time.Duration{12 * time.Millisecond, 30 * time.Millisecond}
	f := []time.Duration{2 * time.Millisecond, 3 * time.Millisecond}
	got := tailBreakdown(d, a, r, f, []bool{false, true})
	if got["count"] != 1 || got["retried"] != 1 || got["post_enqueue_mean_ms"] != 22.0 || got["mostly_waiting"] != 1 || r[0] != 12*time.Millisecond {
		t.Fatal(got)
	}
}

// Use only arrivals strictly inside the measured blackout. The event log
// truncates milliseconds. Round isolation up and promotion down so that the
// lower bound cannot include a review which was already in flight.
func outageBreakdown(t *testing.T, events []map[string]any, rate int, replies []time.Duration, retried []bool) map[string]any {
	t.Helper()
	var isolated, fenced, promoted time.Duration
	for _, event := range events {
		switch event["action"] {
		case "isolate":
			isolated = time.Duration(event["end_ms"].(int64)+1) * time.Millisecond
		case "fence":
			fenced = time.Duration(event["end_ms"].(int64)) * time.Millisecond
		case "promote":
			promoted = time.Duration(event["start_ms"].(int64)) * time.Millisecond
		}
	}
	if isolated <= 0 || fenced <= isolated || promoted < fenced {
		t.Fatal("invalid isolation timeline")
	}
	floor := make([]time.Duration, len(replies))
	var after []time.Duration
	var retries int
	for i, elapsed := range replies {
		due := time.Duration(i) * time.Second / time.Duration(rate)
		if due < isolated || due >= promoted {
			continue
		}
		floor[i] = promoted - due
		if elapsed < floor[i] {
			t.Fatal("reply for a new ID during isolation")
		}
		after = append(after, elapsed-floor[i])
		if retried[i] {
			retries++
		}
	}
	if len(after) == 0 {
		t.Fatal("no scheduled arrivals during isolation")
	}
	return map[string]any{
		"arrivals": len(after), "retried": retries, "floor_p99_ms": percentile(floor, .99),
		"slowest":                blackoutOverlap(rate, replies, isolated, fenced, promoted),
		"fenced_to_promotion_ms": (promoted - fenced).Milliseconds(),
		"first_ms":               slices.Min(after).Milliseconds(), "p50_ms": percentile(after, .5),
		"p99_ms": percentile(after, .99), "last_ms": slices.Max(after).Milliseconds(),
	}
}

func TestOutageFloorUsesTheWholeSchedule(t *testing.T) {
	events := []map[string]any{
		{"action": "isolate", "end_ms": int64(999)},
		{"action": "fence", "end_ms": int64(1500)},
		{"action": "promote", "start_ms": int64(2000)},
	}
	replies := make([]time.Duration, 200)
	retries := make([]bool, 200)
	for i := 50; i < 100; i++ {
		replies[i] = time.Duration(100-i)*20*time.Millisecond + 37*time.Millisecond
	}
	retries[49], retries[50], retries[100] = true, true, true
	r := outageBreakdown(t, events, 50, replies, retries)
	if r["floor_p99_ms"] != 960.0 || r["arrivals"] != 50 || r["p99_ms"] != 37.0 || r["retried"] != 1 {
		t.Fatal(r)
	}
}

// Split each slow receipt at the observed intervention boundaries. Some
// requests start before isolation. Others can arrive after the promotion.
// Mixing separate percentiles would not describe any particular receipt.
func blackoutOverlap(rate int, replies []time.Duration, isolated, fenced, promoted time.Duration) map[string]float64 {
	tail := slowest(replies)
	var totals [4]time.Duration
	for _, i := range tail {
		start := time.Duration(i) * time.Second / time.Duration(rate)
		end := start + replies[i]
		for j, boundary := range []time.Duration{isolated, fenced, promoted, end} {
			cut := max(start, min(end, boundary))
			totals[j] += cut - start
			start = cut
		}
	}
	result := map[string]float64{}
	for j, key := range []string{"before_isolation_mean_ms", "to_fence_mean_ms", "to_promotion_mean_ms", "after_promotion_start_mean_ms"} {
		result[key] = math.Round(float64(totals[j])/float64(len(tail))/1e4) / 100
	}
	return result
}

func TestBlackoutOverlapKeepsTheSameTail(t *testing.T) {
	replies := make([]time.Duration, 200)
	replies[1] = 7 * time.Second
	replies[6] = 6 * time.Second
	r := blackoutOverlap(1, replies, 2*time.Second, 3*time.Second, 5*time.Second)
	if r["before_isolation_mean_ms"] != 500 || r["to_fence_mean_ms"] != 500 || r["to_promotion_mean_ms"] != 1000 || r["after_promotion_start_mean_ms"] != 4500 {
		t.Fatal(r)
	}
}

type flowWindow struct {
	Due            int   `json:"due"`
	Dispatched     int   `json:"dispatched"`
	AtSource       int   `json:"at_source"`
	OldestSourceMS int64 `json:"oldest_source_ms"`
	Durable        int   `json:"durable"`
	Confirmed      int   `json:"confirmed"`
	Outstanding    int   `json:"outstanding"`
}

// Count completions in wall time, independently of the arrival cohorts.
// Keep the drain after arrivals end. A repeated POST is still one review.
func deliveryFlow(rate int, dispatch, durable, replies []time.Duration) []flowWindow {
	var windows []flowWindow
	const width = 5 * time.Second
	arrival := func(i int) time.Duration { return time.Duration(i) * time.Second / time.Duration(rate) }
	for i, latency := range replies {
		due := arrival(i)
		sent, saved, received := due+dispatch[i], due+durable[i], due+latency
		for len(windows) <= int(max(sent, saved, received)/width) {
			windows = append(windows, flowWindow{})
		}
		windows[due/width].Due++
		windows[sent/width].Dispatched++
		windows[saved/width].Durable++
		windows[received/width].Confirmed++
	}
	// Cursors may overtake each other. Advance only past rows that
	// have actually left the source before this interval ends.
	var arrived, dispatched, confirmed, oldest int
	for i, w := range windows {
		arrived += w.Due
		dispatched += w.Dispatched
		confirmed += w.Confirmed
		windows[i].Outstanding = arrived - confirmed
		windows[i].AtSource = arrived - dispatched
		end := time.Duration(i+1) * width
		for oldest < arrived && arrival(oldest)+dispatch[oldest] < end {
			oldest++
		}
		if oldest < arrived {
			windows[i].OldestSourceMS = (end - arrival(oldest)).Milliseconds()
		}
	}
	return windows
}

// At most floor(N/100) reviews can exceed the nearest-rank p99. Even
// if those are the oldest outstanding reviews, the rest span at least
// this many arrival intervals. No FIFO assumption is necessary.
func backlogFloor(count, peak, rate int) float64 {
	intervals := max(0, peak-count/100-1)
	minimum := time.Duration(intervals) * time.Second / time.Duration(rate)
	return math.Round(float64(minimum)/1e4) / 100
}

// Follow the same review through both sides of admission. A delayed producer
// can leave input upstream even while the durable outbox remains small.
func backlogReport(p stage, limit int, senders []*loadSender, durable, replies []time.Duration) map[string]any {
	var deferred, full, overlap int
	for _, s := range senders {
		deferred += s.deferred
		full += s.full
	}
	after := make([]time.Duration, len(replies))
	for i := range replies {
		// The lock can pass to a consumer before the producer samples its clock.
		if replies[i] < durable[i] {
			overlap++
		}
		after[i] = max(0, replies[i]-durable[i])
	}
	due := make([]time.Duration, len(replies))
	peak := func(a, b []time.Duration) int { return slices.Max(awaitingReceipts(p, a, b)) }
	outstanding := peak(due, replies)
	return map[string]any{
		"per_outbox": limit, "total_limit": limit * len(senders),
		"peak_upstream_1s": peak(due, durable), "peak_accepted_1s": peak(durable, replies),
		"peak_outstanding_1s": outstanding,
		"floor_p99_ms":        backlogFloor(len(replies), outstanding, p.rate),
		"deferred_reviews":    deferred, "full_attempts": full,
		"after_enqueue_p99_ms": percentile(after, .99), "clock_overlap": overlap,
	}
}

func TestBacklogSeparatesDelayedAdmissionFromQueuedWork(t *testing.T) {
	d := time.Second
	senders := []*loadSender{{full: 3, deferred: 2}, {}}
	p := stage{"pressure", 5, 1}
	got := backlogReport(p, 8, senders, []time.Duration{2 * d, d, 0}, []time.Duration{4 * d, 3 * d, d})
	if got["peak_upstream_1s"] != 2 || got["peak_accepted_1s"] != 3 || got["peak_outstanding_1s"] != 3 || got["after_enqueue_p99_ms"] != 2000.0 || got["total_limit"] != 16 || got["deferred_reviews"] != 2 || got["full_attempts"] != 3 {
		t.Fatal(got)
	}
}

func TestPostOutcomesIncludeDrain(t *testing.T) {
	s := new(loadSender)
	enc := json.NewEncoder(&s.timings)
	for _, phase := range []string{"scan", "read", "persist", "poll", "pace"} {
		check(t, enc.Encode(phaseSample{phase, 100, 10}))
	}
	check(t, enc.Encode(senderSample{phaseSample{"post", 4_999_999, 10}, "confirmed", ""}))
	check(t, enc.Encode(senderSample{phaseSample{"post", 5_000_000, 10}, "unavailable", ""}))
	check(t, enc.Encode(senderSample{phaseSample{"post", 11_000_000, 10}, "unavailable", ""}))
	got := phaseSummary(t, []*loadSender{s}, time.Unix(0, 0), 10)
	bins, ok := got["post"].(map[string]any)["outcomes_5s"].(map[int64]map[string]int)
	if !ok || len(bins) != 3 || bins[0]["confirmed"] != 1 || bins[5]["unavailable"] != 1 || bins[10]["unavailable"] != 1 {
		t.Fatalf("missing outcome windows including drain: %v", bins)
	}
}

func TestCheckpointTailKeepsConfirmationCohort(t *testing.T) {
	// The slowest observed confirmation need not have the slowest HTTP reply.
	confirmed := make([]time.Duration, 100)
	observed := make([]deliveryClock, len(confirmed))
	confirmed[5], confirmed[6] = 10*time.Second, 9*time.Second
	observed[5] = deliveryClock{6 * time.Second, 8 * time.Second, 250 * time.Millisecond, true, sourceOffer{start: time.Second, end: 2 * time.Second, behind: 800 * time.Millisecond, blocked: 700 * time.Millisecond}}
	observed[6] = deliveryClock{time.Second, 9 * time.Second, time.Second, false, sourceOffer{}}
	got := checkpointTail(confirmed, observed)
	want := map[string]float64{"count": 1, "retried": 1, "late_at_source_mean_ms": 800, "credit_wait_mean_ms": 0, "window_blocked_mean_ms": 700, "before_journal_mean_ms": 6000, "before_pipe_mean_ms": 1000, "pipe_write_mean_ms": 1000, "after_pipe_mean_ms": 4000, "pipe_overlaps": 0, "queue_mean_ms": 1750, "last_post_mean_ms": 250, "observation_mean_ms": 2000}
	if len(got) != len(want) {
		t.Fatal(got)
	}
	for name, expected := range want {
		if got[name] != expected {
			t.Fatal(name, got)
		}
	}
}

// Replaying a retained file must not erase the original producer stall.
type sourceOffer struct {
	start, end              time.Duration
	behind, credit, blocked time.Duration
	wall                    time.Time
}

func (o *sourceOffer) record(due, reached, granted, began, finished time.Time) {
	if o.wall.IsZero() {
		*o = sourceOffer{start: began.Sub(due), end: finished.Sub(due), wall: began.Round(0), behind: reached.Sub(due), credit: granted.Sub(reached)}
	}
}

// The scheduled arrival and the observer use a monotonic clock. The
// subprocess stores wall timestamps. Join them at the first successful
// write, before which the producer cannot have seen this line.
func (o sourceOffer) delivery(e entry, observed time.Duration) (deliveryClock, error) {
	if o.wall.IsZero() || o.behind < 0 || o.credit < 0 || o.start < o.behind+o.credit || o.end < o.start {
		return deliveryClock{}, fmt.Errorf("invalid producer handoff: start=%s end=%s", o.start, o.end)
	}
	created := time.UnixMilli(e.Created).Sub(o.wall)
	reply := time.UnixMicro(e.ReceivedAt).Sub(o.wall)
	if created <= -time.Millisecond || e.FinalAttemptUS <= 0 || e.FinalAttemptUS > math.MaxInt64/int64(time.Microsecond) {
		return deliveryClock{}, fmt.Errorf("invalid journal time: enqueue=%s attempt_us=%d", created, e.FinalAttemptUS)
	}
	// A millisecond timestamp can round down across the start of the write.
	created = max(0, created)
	final := time.Duration(e.FinalAttemptUS) * time.Microsecond
	if reply < created || final > reply-created+time.Microsecond || reply > observed-o.start+time.Microsecond {
		return deliveryClock{}, fmt.Errorf("invalid receipt order: enqueue=%s attempt=%s reply=%s observed=%s", created, final, reply, observed-o.start)
	}
	return deliveryClock{o.start + created, o.start + reply, final, e.Attempts > 1, o}, nil
}

// Created is sampled inside the enqueue transaction before writing, to
// millisecond precision. Charge the journal sync to the queue, not the source.
type deliveryClock struct {
	created, reply, final time.Duration
	retried               bool
	offer                 sourceOffer
}

func checkpointTail(confirmed []time.Duration, clocks []deliveryClock) map[string]float64 {
	tail := slowest(confirmed)
	var totals [10]time.Duration
	var overlap int
	var retries int
	for _, i := range tail {
		c := clocks[i]
		totals[0] += c.created
		totals[1] += c.reply - c.created - c.final
		totals[2] += c.final
		totals[3] += confirmed[i] - c.reply
		// A subprocess can enqueue before the writer returns from Write.
		// Bound pipe attribution by the measured pre-journal interval.
		start, end := min(c.created, c.offer.start), min(c.created, c.offer.end)
		if c.offer.end > c.created {
			overlap++
		}
		totals[4] += start
		totals[5] += end - start
		totals[6] += c.created - end
		totals[7] += c.offer.behind
		totals[8] += c.offer.credit
		totals[9] += c.offer.blocked
		if c.retried {
			retries++
		}
	}
	result := map[string]float64{"count": float64(len(tail)), "retried": float64(retries), "pipe_overlaps": float64(overlap)}
	for k, name := range []string{"before_journal_mean_ms", "queue_mean_ms", "last_post_mean_ms", "observation_mean_ms", "before_pipe_mean_ms", "pipe_write_mean_ms", "after_pipe_mean_ms", "late_at_source_mean_ms", "credit_wait_mean_ms", "window_blocked_mean_ms"} {
		result[name] = math.Round(float64(totals[k])/float64(len(tail))/1e4) / 100
	}
	return result
}

func TestAttemptsAfterUnavailable(t *testing.T) {
	s := new(loadSender)
	d := consumer{timings: json.NewEncoder(&s.timings)}
	now := time.Now()
	for _, phase := range []string{"scan", "read", "persist", "poll", "pace"} {
		d.observe(phase, now)
	}
	row := entry{ID: uuid(4), Code: 503, Attempts: 1, Body: []byte("private body")}
	for _, tc := range []attempt{
		{code: 200}, {code: 201}, {code: 429, retry: true, err: errReply},
		{code: 503, retry: true, err: errReply}, {retry: true, err: errReply}, {code: 200, err: errReply},
	} {
		d.recordPost(now, row, tc)
	}
	row.Code = 429
	d.recordPost(now, row, attempt{code: 201})
	if bytes.Contains(s.timings.Bytes(), []byte(row.ID)) || bytes.Contains(s.timings.Bytes(), row.Body) {
		t.Fatal("evidence in timings")
	}
	post := phaseSummary(t, []*loadSender{s}, now, 1)["post"].(map[string]any)
	seen := post["after_503"].(map[string]int)
	if len(seen) != 6 {
		t.Fatal(seen)
	}
	for _, result := range []string{"replayed", "created", "overload", "unavailable", "unconfirmed", "other"} {
		if seen[result] != 1 {
			t.Fatal(result, seen)
		}
	}
	if post["outcomes"].(map[string]int)["confirmed"] != 3 {
		t.Fatal("changed attempt totals")
	}
}

// Five-second counts use each line's original due time, including after
// restart. The gauges partition all due but unconfirmed lines at the end
// of the interval. The driver can be late before it asks for any credit.
type sourceWindow struct {
	Due                int   `json:"due"`
	Offered            int   `json:"offered"`
	Replies            int   `json:"replies"`
	Confirmed          int   `json:"confirmed"`
	Unreached          int   `json:"unreached"`
	Waiting            int   `json:"waiting_for_credit"`
	Reading            int   `json:"reading"`
	AwaitingReply      int   `json:"awaiting_reply"`
	AwaitingCheckpoint int   `json:"awaiting_checkpoint"`
	OldestMS           int64 `json:"oldest_source_ms"`
}

func checkpointFlow(rate int, clocks []deliveryClock, complete []time.Duration) []sourceWindow {
	const width = 5 * time.Second
	due := func(i int) time.Duration { return time.Duration(i) * time.Second / time.Duration(rate) }
	var windows []sourceWindow
	var reachedAt, grantedAt []int
	for i, c := range clocks {
		at := due(i)
		end := at + complete[i]
		for len(windows) <= int(end/width) {
			windows = append(windows, sourceWindow{})
			reachedAt = append(reachedAt, 0)
			grantedAt = append(grantedAt, 0)
		}
		windows[at/width].Due++
		reachedAt[(at+c.offer.behind)/width]++
		grantedAt[(at+c.offer.behind+c.offer.credit)/width]++
		windows[(at+c.offer.start)/width].Offered++
		// The wall clock join allows one microsecond of rounding.
		windows[min(at+c.reply, end)/width].Replies++
		windows[end/width].Confirmed++
	}
	var arrived, reached, granted, offered, replied, confirmed, oldest int
	for i := range windows {
		w := &windows[i]
		arrived += w.Due
		reached += reachedAt[i]
		granted += grantedAt[i]
		offered += w.Offered
		replied += w.Replies
		confirmed += w.Confirmed
		w.Unreached = arrived - reached
		w.Waiting = reached - granted
		w.Reading = granted - offered
		w.AwaitingReply = offered - replied
		w.AwaitingCheckpoint = replied - confirmed
		end := time.Duration(i+1) * width
		for oldest < arrived && due(oldest)+clocks[oldest].offer.start < end {
			oldest++
		}
		if oldest < arrived {
			w.OldestMS = (end - due(oldest)).Milliseconds()
		}
	}
	return windows
}

func TestArrivalTailUsesOriginalScheduleThroughRecovery(t *testing.T) {
	// At 20/s, line 101 falls exactly on the boundary. Its delay ties
	// with an earlier sample but it still belongs to the next interval.
	confirmations := make([]time.Duration, 201)
	confirmations[99], confirmations[100] = 11*time.Second, 11*time.Second
	confirmations[0] = 5 * time.Second
	confirmations[200] = 15 * time.Second
	rows := arrivalTail(20, confirmations)
	if len(rows) != 3 || rows[0].Tail != 1 || rows[5].Tail != 1 || rows[10].Tail != 1 || rows[0].Late != 1 || rows[5].Late != 1 || rows[10].Late != 1 || rows[10].P99 != 15000 || rows[0].P99 != 5000 {
		t.Fatal(rows)
	}
	if confirmations[0] != 5*time.Second || confirmations[99] != 11*time.Second {
		t.Fatal("reordered scheduled confirmations")
	}
}

// A checkpoint can advance after arrivals end. Charge each latency to
// the original due time so a stall cannot disappear into the drain.
type arrivalWindow struct {
	P99  float64 `json:"confirmation_p99_ms"`
	Tail int     `json:"in_slowest_percent"`
	Late int     `json:"over_five_seconds"`
}

func arrivalTail(rate int, confirmed []time.Duration) map[int]arrivalWindow {
	width := 5 * rate
	rows := make(map[int]arrivalWindow)
	for start := 0; start < len(confirmed); start += width {
		batch := confirmed[start:min(start+width, len(confirmed))]
		row := arrivalWindow{P99: percentile(batch, .99)}
		for _, elapsed := range batch {
			if elapsed > 5*time.Second {
				row.Late++
			}
		}
		rows[start/rate] = row
	}
	for _, i := range slowest(confirmed) {
		bucket := i / width * 5
		row := rows[bucket]
		row.Tail++
		rows[bucket] = row
	}
	return rows
}
