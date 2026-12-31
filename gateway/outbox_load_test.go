package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestOutboxArrivalRate(t *testing.T) {
	for _, v := range []string{"", "0", "-1", "161", "invalid"} {
		t.Setenv("OUTBOX_RATE", v)
		if schedule("outbox") != nil || schedule("contention") != nil {
			t.Fatal("invalid rate accepted", v)
		}
	}
	t.Setenv("OUTBOX_RATE", "24")
	for _, mode := range []string{"outbox", "contention"} {
		s := schedule(mode)
		if len(s) != 1 || s[0].rate != 24 || s[0].seconds != 60 {
			t.Fatal("unexpected outbox schedule", s)
		}
	}
}

func loadAdaptive(t *testing.T) bool {
	t.Helper()
	switch os.Getenv("LOAD_ADAPTIVE") {
	case "1":
		return true
	case "", "0":
		return false
	default:
		t.Fatal("expected LOAD_ADAPTIVE=0 or 1")
		return false
	}
}

func loadCapacity(t *testing.T) int {
	t.Helper()
	if raw, ok := os.LookupEnv("OUTBOX_LIMIT"); ok {
		n, err := strconv.Atoi(raw)
		if err != nil || n < groupSize || n > maxPending {
			t.Fatal("invalid OUTBOX_LIMIT")
		}
		return n
	}
	return defaultPending
}

type loadSender struct {
	events         chan<- checkpointPageResult
	flushAfter     time.Duration
	fold           bool
	slow           bool
	plan           sourcePlan
	timings        bytes.Buffer
	writes         []phaseSample
	deferred, full int
	addresses      string
	dir            string
	box            *outbox
	cmd            *exec.Cmd
	stopWatch      func()
	dropped        map[string]bool
}

func (s *loadSender) start(t *testing.T, d *service) {
	t.Helper()
	rate := "40"
	if s.slow {
		rate = strconv.Itoa(s.plan.Ceiling)
	}
	cmd := exec.CommandContext(t.Context(), d.binary, "outbox", "drain", "-watch", "-rate", rate, "-dir", s.box.root,
		"-to", "https://"+d.addr, "-identity", s.dir)
	if s.flushAfter != 0 {
		cmd.Args = append(cmd.Args, "-flush-after", s.flushAfter.String())
	}
	if s.events != nil {
		cmd.Args = append(cmd.Args, "-emit-checkpoints")
		cmd.Stdout = &checkpointPipe{events: s.events}
	}
	if s.fold {
		cmd.Args = append(cmd.Args, "-advance")
	}
	if d.lab != nil && d.lab.drain {
		cmd.Args = append(cmd.Args, "-finish-current")
	}
	if s.slow && s.plan.Start > 0 {
		cmd.Args = append(cmd.Args, "-start-rate", strconv.Itoa(s.plan.Start))
	}
	if s.addresses != "" {
		cmd.Args = append(cmd.Args, "-routes", s.addresses)
	}
	if os.Getenv("LOAD_TIMINGS") == "1" {
		cmd.Args = append(cmd.Args, "-timings")
		cmd.Stderr = &s.timings
	}
	cmd.Env = []string{"GOMAXPROCS=1"}
	check(t, cmd.Start())
	s.cmd = cmd
}

func (s *loadSender) stop(t *testing.T, kill bool) {
	t.Helper()
	if stop := s.stopWatch; stop != nil {
		s.stopWatch = nil
		stop()
		return
	}
	if s.cmd == nil {
		return
	}
	if kill {
		check(t, s.cmd.Process.Kill())
	} else {
		check(t, s.cmd.Process.Signal(syscall.SIGTERM))
	}
	s.waitStopped(t, kill)
}

func (s *loadSender) waitStopped(t *testing.T, kill bool) {
	t.Helper()
	cmd := s.cmd
	s.cmd = nil
	err := cmd.Wait()
	if pipe, ok := cmd.Stdout.(*checkpointPipe); ok && !kill && len(pipe.pending) > 0 {
		t.Fatal("incomplete checkpoint on clean shutdown")
	}
	// A killed process may have been writing a sample. Keep only complete
	// records so a restarted sender cannot join two unrelated lines.
	if b := s.timings.Bytes(); len(b) > 0 && b[len(b)-1] != '\n' {
		s.timings.Truncate(bytes.LastIndexByte(b, '\n') + 1)
	}
	if kill {
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != -1 {
			t.Fatal("sender exited before interruption")
		}
	} else if err != nil {
		t.Fatal("sender exited before clean shutdown", err)
	}
}

// Ask all watches to stop before waiting for any one reply. The sources
// continue to offer new reviews against their original arrival times.
func drainWatches(t *testing.T, senders []*loadSender) {
	t.Helper()
	for _, s := range senders {
		if s.cmd == nil {
			t.Fatal("missing sender at planned handoff")
		}
		check(t, s.cmd.Process.Signal(syscall.SIGTERM))
	}
	for _, s := range senders {
		s.waitStopped(t, false)
	}
}

func outstanding(t *testing.T, senders []*loadSender) int {
	t.Helper()
	total := 0
	for _, s := range senders {
		ids, err := s.box.pendingIDs()
		check(t, err)
		total += len(ids)
	}
	return total
}

type pressureSample struct {
	duration, suspended time.Duration
	err                 error
}

// Compete for the producer's two Go execution slots without exhausting
// the whole workstation. Only the disposable gateway is ever suspended.
func contend(ctx context.Context, child *os.Process) <-chan pressureSample {
	started := time.Now()
	done := make(chan pressureSample, 1)
	ctx, stop := context.WithCancel(ctx)
	var tasks sync.WaitGroup
	for range 8 {
		tasks.Go(func() {
			block := make([]byte, 32<<10)
			for ctx.Err() == nil {
				for range 32 {
					_ = fingerprint(block)
				}
				runtime.Gosched()
			}
		})
	}
	go func() {
		var err error
		var suspended time.Duration
		defer func() {
			_ = child.Signal(syscall.SIGCONT)
			stop()
			tasks.Wait()
			done <- pressureSample{time.Since(started), suspended, err}
		}()
		// Withhold four fifths of the listener's scheduling time.
		for range 180 {
			if err = child.Signal(syscall.SIGSTOP); err != nil {
				return
			}
			pause := time.Now()
			if err = waitUntil(ctx, pause.Add(80*time.Millisecond)); err != nil {
				return
			}
			if err = child.Signal(syscall.SIGCONT); err != nil {
				return
			}
			suspended += time.Since(pause)
			if err = waitUntil(ctx, time.Now().Add(20*time.Millisecond)); err != nil {
				return
			}
		}
	}()
	return done
}

type submission struct {
	index int
	raw   []byte
	when  time.Time
}

func loadGroupSize() (int, error) {
	if raw, ok := os.LookupEnv("OUTBOX_GROUP"); ok {
		size, err := strconv.Atoi(raw)
		if err != nil || size < 1 || size > groupSize {
			return 0, errBox
		}
		return size, nil
	}
	return 1, nil
}

func loadGroupWait(t *testing.T) time.Duration {
	if raw, ok := os.LookupEnv("OUTBOX_WAIT"); ok {
		d, err := time.ParseDuration(raw)
		if err != nil || d < time.Millisecond || d > time.Second {
			t.Fatal("invalid group wait")
		}
		return d
	}
	return defaultGroupWait
}

// A producer owns each input until the whole group is committed. Time spent
// waiting for the next item counts toward the scheduled-to-durable interval.
func produce(ctx context.Context, box *outbox, size int, groupWait time.Duration, work <-chan submission, duration []time.Duration, sender *loadSender) error {
	// Windowed sources use an unbuffered handoff. Match ingest, whose
	// dwell timer starts on reading the first available row. Preserve
	// job.when for every latency, including time blocked at the source.
	arrived := func(job submission) time.Time { return job.when }
	if box.windowed {
		arrived = func(submission) time.Time { return time.Now() }
	}
	for {
		batch, err := collect(ctx, work, size, groupWait, arrived)
		if err != nil || len(batch) == 0 {
			return err
		}
		rows := make([]evidence, len(batch))
		for i, job := range batch {
			rows[i] = evidence{uuid(job.index + 1), job.raw}
		}
		retry := box.capacityWait(2 * time.Minute)
		deferred := false
		for len(rows) > 0 {
			var began time.Time
			saved := 1
			refused, err := retry.run(ctx, func() error {
				began = time.Now()
				if box.grouped {
					committed, err := box.storeRows(rows, box.windowed)
					saved = len(committed)
					return err
				}
				_, err := box.enqueue(rows[0].ID, rows[0].Body)
				return err
			})
			if err != nil {
				return err
			}
			if refused > 0 {
				if !deferred {
					sender.deferred += len(rows)
					deferred = true
				}
				sender.full += refused
			}
			now := time.Now()
			sender.writes = append(sender.writes, phaseSample{"enqueue", now.UnixMicro(), now.Sub(began).Microseconds()})
			for _, job := range batch[:saved] {
				duration[job.index] = now.Sub(job.when)
			}
			batch = batch[saved:]
			rows = rows[saved:]
		}
	}
}

func (d *service) measureOutboxes(t *testing.T, p stage, ids []string, messages *os.File, journal string) {
	t.Helper()
	limit := loadCapacity(t)
	plan, err := sourceSettings(p.name, limit)
	check(t, err)
	input := bufio.NewReaderSize(messages, maxBody+1)
	groupWait := loadGroupWait(t)
	size, err := loadGroupSize()
	check(t, err)
	durableFaults := p.name == "durable-faults"
	if durableFaults {
		plan = sourcePlan{Window: 4, Peers: participants, Ceiling: 12, Start: 2, Split: true}
		if size == 1 {
			t.Fatal("durable-faults requires OUTBOX_GROUP greater than one")
		}
	}
	senders := make([]*loadSender, len(ids))
	origin := "https://" + d.addr
	count := p.seconds * p.rate
	var offsets []int64
	if plan.Split {
		offsets, err = sourceOffsets(input, count)
		check(t, err)
	}
	duration := make([]time.Duration, count)
	dispatch := make([]time.Duration, count)
	jobs := make([]chan submission, len(ids))
	var producers sync.WaitGroup
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	parent := d.storage.senders
	// No connection between the drainers and the input file. The only
	// source of a retry after SIGKILL is each sender's on-disk queue.
	for i, dir := range ids {
		cfg, err := loadIdentity(dir, false)
		check(t, err)
		box, err := createBox(filepath.Join(parent, fmt.Sprintf("outbox-%d", i)), binding(origin, cfg), size > 1, limit)
		check(t, err)
		s := &loadSender{dir: dir, box: box, slow: i < plan.Peers, plan: plan}
		if d.lab != nil {
			if !box.grouped {
				t.Fatal("replication profile requires OUTBOX_GROUP greater than one")
			}
			s.addresses = d.addr + "," + d.lab.other.addr
			if i%2 == 1 {
				s.addresses = d.lab.other.addr + "," + d.addr
			}
		}
		senders[i] = s
		t.Cleanup(func() { s.stop(t, true) })
		if durableFaults {
			s.watchLoss(t, origin, count)
		} else {
			s.start(t, d)
		}
		width, buffer := size, groupSize
		if plan.Window > 0 {
			box, err = box.producerWindow(plan.Window)
			check(t, err)
			width = min(width, plan.Window)
			buffer = 0
		}
		work := make(chan submission, buffer)
		jobs[i] = work
		producers.Go(func() {
			if err := produce(ctx, box, width, groupWait, work, duration, s); err != nil {
				t.Error("enqueue failed", err)
				cancel()
			}
		})
	}
	if p.name == "contention" {
		old := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(old)
	}
	var pressure <-chan pressureSample
	var sample pressureSample
	var faults []map[string]any
	pressureEvents := map[int]string{3: "load_start", 10: "senders_down", 17: "senders_up", 24: "load_join", 26: "first_down", 28: "first_up", 34: "lock_start", 42: "lock_join", 46: "rotate", 48: "check"}
	// A synchronized start can be minutes away. Start the sampler only
	// after that wait so its first interval covers the scheduled arrivals.
	start := loadStart(t)
	if d.lab != nil && os.Getenv("LOAD_TIMINGS") == "1" {
		d.lab.change(t, "sample")
	}
	admissions := make(chan error, 1)
	go func() {
		if plan.Split {
			admissions <- independentArrivals(ctx, messages, offsets, start, p.rate, dispatch, jobs)
			return
		}
		admissions <- arrivals(ctx, input, start, p.rate, dispatch, jobs)
	}()
	events := interventions(p.name)
	for at := range p.seconds {
		check(t, waitUntil(ctx, start.Add(time.Duration(at)*time.Second)))
		// Never poll the queues in the intervention loop. A local fsync can
		// otherwise postpone the outages this test is trying to measure.
		if durableFaults {
			stage, tick := faultStage(at)
			d.fault(t, stage, tick)
		}
		if d.lab != nil && events[at] != "" {
			d.lab.intervene(t, d, senders, events[at], start)
			// Same isolation period and receipt comparison. Only remove the
			// artificial pause between verified fencing and promotion.
			if events[at] == "fence" && afterFence(p.name) {
				d.lab.intervene(t, d, senders, "promote", start)
			}
		}
		// A reproducible deficit without consuming the host's CPU or disk.
		// Arrivals continue through the restart, including work still upstream.
		if constrained(p.name) && at == p.seconds-30 {
			begin := time.Since(start)
			for _, s := range senders {
				s.stop(t, true)
			}
			for _, s := range senders {
				s.slow = false
				s.start(t, d)
			}
			faults = append(faults, map[string]any{"action": "restore_rate", "start_ms": begin.Milliseconds(), "end_ms": time.Since(start).Milliseconds()})
		}
		if action := pressureEvents[at]; p.name == "contention" && action != "" {
			begin := time.Since(start)
			switch at {
			case 3:
				pressure = contend(ctx, d.cmd.Process)
			case 10:
				for _, s := range senders {
					s.stop(t, true)
				}
			case 17:
				for _, s := range senders {
					s.start(t, d)
				}
			case 24:
				sample = <-pressure
				check(t, sample.err)
				t.Logf("service suspended for %.2f s during %.2f s of CPU contention", sample.suspended.Seconds(), sample.duration.Seconds())
			case 26:
				d.stop(t, true)
			case 28:
				d.start(t)
			case 34, 42:
				d.fault(t, stage{name: "writer_lock", rate: 1}, at-31)
			case 46, 48:
				d.fault(t, stage{name: "rotate", rate: 1}, at-43)
			}
			faults = append(faults, map[string]any{"action": action, "start_ms": begin.Milliseconds(), "end_ms": time.Since(start).Milliseconds()})
		}
	}
	if durableFaults {
		d.joinLock(t)
	}
	check(t, <-admissions)
	producers.Wait()
	check(t, ctx.Err())
	admitted := start
	for i, elapsed := range duration {
		persisted := start.Add(time.Duration(i)*time.Second/time.Duration(p.rate) + elapsed)
		if persisted.After(admitted) {
			admitted = persisted
		}
	}

	pending := outstanding(t, senders)
	t.Logf("durably queued %d, %d still pending", count, pending)
	for outstanding(t, senders) > 0 {
		if time.Since(admitted) > 120*time.Second {
			t.Fatal("outbox did not recover")
		}
		time.Sleep(250 * time.Millisecond)
	}
	elapsed := time.Since(start)
	for _, s := range senders {
		s.stop(t, false)
	}
	d.stop(t, false)
	if d.lab != nil {
		d.lab.other.stop(t, false)
	}
	receipts := make([]string, count)
	codes := map[int]int{}
	latencies := make([]time.Duration, count)
	final := make([]time.Duration, count)
	retried := make([]bool, count)
	attempts, discarded := 0, 0
	for i := range count {
		e, err := senders[i%len(senders)].box.get(uuid(i+1), false)
		check(t, err)
		if e.State != "confirmed" || !(e.Code == 200 || e.Code == 201) || len(e.Body) != 0 {
			t.Fatal("unexpected durable state")
		}
		if senders[i%len(senders)].dropped[e.ID] {
			if e.Code != 200 || e.Attempts < 2 {
				t.Fatal("missing replay for discarded receipt", i)
			}
			discarded++
		}
		due := start.Add(time.Duration(i) * time.Second / time.Duration(p.rate))
		latencies[i] = time.UnixMicro(e.ReceivedAt).Sub(due)
		final[i] = time.Duration(e.FinalAttemptUS) * time.Microsecond
		retried[i] = e.Attempts > 1
		if latencies[i] < 0 {
			t.Fatal("invalid receipt time")
		}
		receipts[i] = e.Receipt
		codes[e.Code]++
		attempts += e.Attempts
	}
	checks := checkIndex(t, d.site, receipts)
	awaiting := awaitingReceipts(p, duration, latencies)
	tail := tailBreakdown(dispatch, duration, latencies, final, retried)
	// Match per-review waits before summarizing each arrival cohort.
	cohorts := map[int]map[string]any{}
	for i := 0; i < count; i += 5 * p.rate {
		end := min(i+5*p.rate, count)
		var waits []time.Duration
		var repeats int
		for j := i; j < end; j++ {
			waits = append(waits, latencies[j]-duration[j]-final[j])
			if retried[j] {
				repeats++
			}
		}
		cohorts[i/p.rate] = map[string]any{"receipt_p99_ms": percentile(latencies[i:end], .99), "waiting_p99_ms": percentile(waits, .99), "retried": repeats}
	}
	var windows []map[string]any
	for begin := 0; begin < count; begin += 15 * p.rate {
		end := min(begin+15*p.rate, count)
		windows = append(windows, map[string]any{"from_s": begin / p.rate, "durable_p99_ms": percentile(duration[begin:end], .99), "receipt_p99_ms": percentile(latencies[begin:end], .99), "dispatch_p99_ms": percentile(dispatch[begin:end], .99)})
	}
	seconds := func(d time.Duration) float64 { return math.Round(d.Seconds()*100) / 100 }
	report := map[string]any{"profile": p.name, "journal": journal, "scheduled": count, "rate": p.rate, "peers": len(senders),
		"tail": tail, "final_attempt_p99_ms": percentile(final, .99),
		"go": runtime.Version(), "platform": runtime.GOOS + "/" + runtime.GOARCH,
		"receipt_p50_ms": percentile(latencies, .50), "receipt_p95_ms": percentile(latencies, .95), "receipt_p99_ms": percentile(latencies, .99), "receipt_max_ms": slices.Max(latencies).Milliseconds(),
		"windows_15s": windows, "recorded_attempts": attempts, "final_codes": codes, "checks": checks,
		"scheduled_to_durable_p50_ms": percentile(duration, .5), "scheduled_to_durable_p95_ms": percentile(duration, .95),
		"scheduled_to_durable_p99_ms": percentile(duration, .99), "dispatch_p99_ms": percentile(dispatch, .99),
		"arrivals_s": seconds(admitted.Sub(start)), "wall_s": seconds(elapsed), "pressure_phase_s": seconds(sample.duration), "gateway_suspended_s": seconds(sample.suspended),
		"pending_at_last_enqueue": pending, "admitted_awaiting_reply": awaiting,
	}
	wait := storageWait
	if raw := os.Getenv("LOAD_STORAGE_WAIT"); raw != "" {
		wait, err = time.ParseDuration(raw)
		check(t, err)
	}
	if constrained(p.name) {
		report["sources"] = plan.cohorts(p, latencies)
	} else if partitioned(p.name) {
		report["source_settings"] = plan
	}
	if durableFaults {
		if discarded != count/lossInterval || discarded == 0 {
			t.Fatalf("discarded %d replies, expected %d", discarded, count/lossInterval)
		}
		report["discarded_replies"] = discarded
		report["source_settings"] = plan
	}
	report["alternate_volume"] = d.storage.volume
	report["storage_wait_ms"] = wait.Milliseconds()
	report["adaptive"] = loadAdaptive(t)
	report["receiver_groups"] = os.Getenv("LOAD_COMMIT_GROUPS") == "1"
	if dwell := os.Getenv("LOAD_COMMIT_WAIT"); dwell != "" {
		v, err := time.ParseDuration(dwell)
		check(t, err)
		report["receiver_wait_us"] = v.Microseconds()
	}
	backlog := backlogReport(p, limit, senders, duration, latencies)
	bound := limit
	if plan.Window > 0 {
		bound = plan.Window
	}
	if backlog["peak_accepted_1s"].(int) > bound*len(ids) {
		t.Fatal("accepted backlog exceeded sender capacity")
	}
	report["backlog"] = backlog
	if d.lockFailed {
		report["writer_lock_failed"] = true
	}
	report["flow_5s"] = deliveryFlow(p.rate, dispatch, duration, latencies)
	if len(faults) > 0 {
		report["events"] = faults
	}
	if os.Getenv("LOAD_TIMINGS") == "1" {
		report["cohorts_5s"] = cohorts
		report["sender_timings"] = phaseSummary(t, senders, start, p.seconds)
	}
	if delay := os.Getenv("LOAD_ADMISSION"); delay != "" {
		v, err := time.ParseDuration(delay)
		check(t, err)
		report["admission_wait_ms"] = v.Milliseconds()
	}
	if warm := os.Getenv("LOAD_WARM"); warm != "" {
		count, err := strconv.Atoi(warm)
		check(t, err)
		report["warm_workers"] = count
	}
	if size > 1 {
		var commits int
		for _, sender := range senders {
			commits += len(sender.writes)
		}
		report["enqueue_commits"] = commits
		if os.Getenv("LOAD_TIMINGS") == "1" {
			report["enqueue_5s"] = enqueueWindows(senders, start)
		}
		report["group_limit"] = size
		report["group_wait_ms"] = groupWait.Milliseconds()
	}
	if d.lab != nil {
		d.lab.checkReplica(t, count, report)
		if partitioned(p.name) {
			proofs := []string{"isolated_live_writer", "promotion_veto", "external_fence"}
			if !shortOutage(p.name) {
				proofs = append(proofs, "wal", "ack")
			}
			for _, name := range proofs {
				if d.lab.partitionChecks[name] != 1 {
					t.Fatalf("missing partition proof for %s", name)
				}
			}
			report["partition_checks"] = d.lab.partitionChecks
			report["outage"] = outageBreakdown(t, d.lab.events, p.rate, latencies, retried)
		}
		if len(events) > 0 {
			if d.lab.blockedStarts != 4 {
				t.Fatal("missing old writer restart challenges")
			}
			report["blocked_old_writer_starts"] = d.lab.blockedStarts
			report["events"] = d.lab.events
			report["confirmed_before_promotion"] = d.lab.confirmed
			report["rows_before_promotion"] = d.lab.prePromotion
		}
	}
	if d.lab != nil || os.Getenv("LOAD_TIMINGS") == "1" {
		d.handlerReport(t, start, report)
	}
	encoded, err := json.Marshal(report)
	check(t, err)
	fmt.Printf("OUTBOX %s\n", encoded)
}

func TestProducerGroupBound(t *testing.T) {
	for _, v := range []string{"", "0", "-2", "9", "bad"} {
		t.Setenv("OUTBOX_GROUP", v)
		if _, err := loadGroupSize(); err == nil {
			t.Fatal("invalid group size accepted")
		}
	}
	t.Setenv("OUTBOX_GROUP", "8")
	groupWait := loadGroupWait(t)
	size, err := loadGroupSize()
	check(t, err)
	b := groupedBox(t, "producer")
	ch := make(chan submission, 10)
	for i := range cap(ch) {
		ch <- submission{i, []byte("review"), time.Now()}
	}
	close(ch)
	sender := new(loadSender)
	duration := make([]time.Duration, cap(ch))
	check(t, produce(t.Context(), b, size, groupWait, ch, duration, sender))
	ids, err := b.pendingIDs()
	check(t, err)
	if len(ids) != 10 || len(sender.writes) != 2 {
		t.Fatal("lost final group or ignored bound")
	}
	for _, elapsed := range duration {
		if elapsed <= 0 {
			t.Fatal("missing arrival time")
		}
	}
}

func TestSustainedDeficitHasTimeToRecover(t *testing.T) {
	t.Setenv("OUTBOX_RATE", "48")
	for _, tc := range []struct {
		name    string
		restore int
	}{{"pressure", 30}, {"pressure-long", 120}} {
		stages := schedule(tc.name)
		if len(stages) != 1 || stages[0].rate != 48 || stages[0].seconds != tc.restore+30 {
			t.Fatal("expected a sustained deficit and a 30-second recovery window", tc.name)
		}
	}
}

func commitSizes(raw string) map[int]int {
	counts := map[int]int{}
	for line := range strings.Lines(raw) {
		prefix, field, ok := strings.Cut(line, " created=")
		if ok && strings.Contains(prefix, "receiver group") && strings.HasSuffix(line, "\n") {
			if n, err := strconv.Atoi(strings.TrimSuffix(field, "\n")); err == nil && n > 0 && n <= maxWorkers {
				counts[n]++
			}
		}
	}
	return counts
}

func TestCommitSummaryCountsOnlyNewReceipts(t *testing.T) {
	var sink bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&sink, nil))
	logGroup(logger, []decision{{Status: 201}, {Status: 201}, {Status: 200}, {Status: 403}})
	logGroup(logger, []decision{{Status: 201}, {Status: 201}, {Status: 201}})
	logGroup(logger, []decision{{Status: 503}, {Status: 503}})
	sink.WriteString("INFO receiver group created=56\nINFO receiver group created=2")
	sizes := commitSizes(sink.String())
	if len(sizes) != 2 || sizes[2] != 1 || sizes[3] != 1 {
		t.Fatal(sizes)
	}
	if strings.Contains(sink.String(), "receipt") {
		t.Fatal("review data in group logs")
	}
}

func TestGroupSettingIsExplicit(t *testing.T) {
	for _, v := range []string{"", "0", "1", "yes", "2", "-1"} {
		enabled, err := commitGroups(v)
		if (err == nil) != (v == "" || v == "0" || v == "1") || enabled != (v == "1") {
			t.Fatal("group setting", v)
		}
	}
}

func (d *service) handlerReport(t *testing.T, start time.Time, report map[string]any) {
	t.Helper()
	gateways := []*service{d}
	if d.lab != nil {
		gateways = append(gateways, d.lab.other)
	}
	served := []int{}
	var handlers []map[int]handlerSample
	var groups []map[int]int
	var failures, locks []map[string]int
	bins := map[int]map[string]int{}
	waitBins := map[int]lockWindow{}
	var refused, attributed, changes, deferred, queued int
	probes := map[string]int{"ready": 0, "unavailable": 0}
	for _, g := range gateways {
		raw := g.responses.raw.String()
		groups = append(groups, commitSizes(raw))
		changes += strings.Count(raw, "admission changed previous=")
		deferred += strings.Count(raw, "standby lookup deferred")
		queued += strings.Count(raw, "queued dispatch deferred")
		probes["ready"] += strings.Count(raw, "storage probe ready=true ")
		probes["unavailable"] += strings.Count(raw, "storage probe ready=false ")
		g.responses.windows(t, start, bins, waitBins)
		samples := handlerTimes(raw)
		handlers = append(handlers, samples)
		refused += samples[429].Count + samples[503].Count
		locks = append(locks, lockTimeouts(raw))
		diag := handlerDiagnostics(raw)
		categorized := 0
		for key, n := range diag {
			if key != "transaction_retries" && key != "retried_reviews" {
				categorized += n
			}
		}
		if categorized != samples[503].Count || diag["unclassified"] != 0 {
			t.Fatal("missing failure category")
		}
		failures = append(failures, diag)
		n := samples[201].Count
		if n == 0 {
			t.Fatal("gateway served no new reviews")
		}
		served = append(served, n)
	}
	for _, window := range bins {
		for _, count := range window {
			attributed += count
		}
	}
	if attributed != refused {
		t.Fatal("incomplete refusal timeline")
	}
	var timed, reported int
	for _, window := range waitBins {
		timed += window.Waits
	}
	for _, gateway := range locks {
		for _, count := range gateway {
			reported += count
		}
	}
	if timed != reported {
		t.Fatal("incomplete lock timeout timeline")
	}
	report["gateway_creates_logged"] = served
	report["admission_changes"] = changes
	report["standby_deferrals"] = deferred
	report["queue_deferrals"] = queued
	report["probe_checks"] = probes
	report["handler_samples"] = handlers
	if os.Getenv("LOAD_COMMIT_GROUPS") == "1" {
		limit := maxWorkers
		if raw := os.Getenv("LOAD_COMMIT_LIMIT"); raw != "" {
			var err error
			limit, err = strconv.Atoi(raw)
			check(t, err)
		}
		for _, sizes := range groups {
			for n := range sizes {
				if n > limit {
					t.Fatal("commit exceeded configured limit")
				}
			}
		}
		report["commit_limit"] = limit
		report["created_per_commit"] = groups
	}
	report["diagnostics"] = failures
	report["lock_timeouts"] = locks
	report["lock_waits_5s"] = waitBins
	report["refusals_5s"] = bins
}
