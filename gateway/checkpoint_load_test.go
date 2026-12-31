package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestCheckpointSchedules(t *testing.T) {
	t.Setenv("OUTBOX_RATE", "48")
	for name, seconds := range map[string]int{"checkpoint-smoke": 8, "checkpoint": 150, "checkpoint-cutover": 300} {
		plan := schedule(name)
		if len(plan) != 1 || plan[0] != (stage{name, seconds, 48}) {
			t.Fatal("missing CLI workload", name)
		}
	}
	for _, rate := range []string{"0", "15", "161", "bad"} {
		t.Setenv("OUTBOX_RATE", rate)
		if schedule("checkpoint") != nil {
			t.Fatal("unsupported source rate", rate)
		}
	}
}

func TestSourceProgressRequiresAnUnbrokenPrefix(t *testing.T) {
	start := time.Now()
	p := checkpointTrace{source: uuid(7), peer: 0, rate: 16, rows: 3, started: start, accepted: make([]time.Duration, 3), complete: make([]time.Duration, 3)}
	point := sourceStatus{sourcePrefix{Source: p.source, Lines: 2}, 1}
	if err := p.observe(point, start.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if p.accepted[1] != time.Second || p.complete[0] != 2*time.Second || p.complete[1] != 0 {
		t.Fatal("wrong completion clock")
	}
	for _, bad := range []sourceStatus{
		{sourcePrefix{Source: p.source, Lines: 1}, 1},
		{sourcePrefix{Source: p.source, Lines: 2}, 0},
		{sourcePrefix{Source: p.source, Lines: 2}, 3},
		{sourcePrefix{Source: uuid(2), Lines: 2}, 1},
		{sourcePrefix{Source: p.source, Lines: 4}, 4},
	} {
		if p.observe(bad, start.Add(4*time.Second)) == nil {
			t.Fatal("invalid progress accepted")
		}
	}
	point.Lines = 3
	point.Confirmed = 3
	if p.observe(point, start.Add(time.Second)) == nil {
		t.Fatal("future arrivals counted")
	}
	check(t, p.observe(point, start.Add(6*time.Second)))
	if p.complete[0] != 2*time.Second || p.complete[1] != 5*time.Second || p.complete[2] != 4*time.Second {
		t.Fatal("lost prefix observations")
	}
}

func checkpointProfile(name string) bool {
	return name == "checkpoint-smoke" || name == "checkpoint" || name == "checkpoint-cutover"
}

// Each source is an independent, retained NDJSON file. The producer never
// sees a row before its scheduled arrival, even when it restarts at byte zero.
type checkpointTrace struct {
	writes                      producerSamples
	sampleErr                   error
	events                      chan checkpointPageResult
	source, queue, path, binary string
	peer, rate, rows            int
	window                      int
	dwell                       time.Duration
	started                     time.Time
	accepted, complete          []time.Duration
	last                        sourceStatus
	bytes                       int64
	digest                      string
	restarts, timeouts          int
	fold                        bool
	folded, saves               int64
	offers                      []sourceOffer
	feed                        *feedWindow
}

func (p *checkpointTrace) due(i int) time.Time {
	return p.started.Add(time.Duration(i*participants+p.peer) * time.Second / time.Duration(p.rate))
}

// Timestamp the first checkpoint observed by an external process, including
// the command's startup, the journal sync and the polling interval. An
// out-of-order receipt cannot advance this clock past an earlier gap.
func (p *checkpointTrace) observe(s sourceStatus, now time.Time) error {
	if s.Source != p.source || s.Lines < p.last.Lines || s.Lines > int64(p.rows) || s.Confirmed < p.last.Confirmed || s.Confirmed > s.Lines ||
		(s.Lines > 0 && now.Before(p.due(int(s.Lines)-1))) {
		return errors.New("invalid source progress")
	}
	for i := int(p.last.Lines); i < int(s.Lines); i++ {
		p.accepted[i] = now.Sub(p.due(i))
	}
	for i := int(p.last.Confirmed); i < int(s.Confirmed); i++ {
		p.complete[i] = now.Sub(p.due(i))
	}
	p.last = s
	p.feed.grant(s.Confirmed)
	return nil
}

func (p *checkpointTrace) command(ctx context.Context, op string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, p.binary, append([]string{"outbox", op, "-dir", p.queue}, args...)...)
	cmd.Env = []string{"GOMAXPROCS=1"}
	return cmd
}

// Only the optional receipt writer can move the anchor between polls.
// The page itself remains bounded even when the anchor has moved.
func (p *checkpointTrace) observePage(page checkpointPageResult, now time.Time) error {
	previous := p.last.Confirmed
	if page.After < previous || (!p.fold && page.After != previous) || page.After > page.Confirmed || page.Confirmed-page.After > checkpointPage ||
		page.More != (page.Confirmed-page.After == checkpointPage && page.Confirmed < page.Lines) {
		return errors.New("unexpected checkpoint page")
	}
	if err := p.observe(page.sourceStatus, now); err != nil {
		return err
	}
	if p.events != nil {
		p.folded += page.Confirmed - previous
		return nil
	}
	p.folded += page.After - previous
	if page.Confirmed > page.After {
		p.saves++
	}
	return nil
}

func (p *checkpointTrace) poll(ctx context.Context) error {
	next := p.started.Add(time.Second + time.Duration(p.peer)*time.Second/participants)
	for {
		if p.events == nil {
			if err := waitUntil(ctx, next); err != nil {
				return err
			}
		}
		page, err := p.nextPage(ctx)
		if err != nil {
			return err
		}
		if err := p.observePage(page, time.Now()); err != nil {
			return err
		}
		status := page.sourceStatus
		if status.Confirmed == int64(p.rows) {
			if status.Bytes != p.bytes || status.Digest != p.digest {
				return errors.New("final source prefix mismatch")
			}
			// Only the final complete audit can release the retained input.
			raw, err := p.command(ctx, "checkpoint").Output()
			if err != nil {
				return fmt.Errorf("audit checkpoint: %w", err)
			}
			var full sourceStatus
			if json.Unmarshal(raw, &full) != nil || full != status {
				return errors.New("final checkpoint disagrees with pages")
			}
			return nil
		}
		if p.events != nil || page.More {
			continue
		}
		next = maxTime(next.Add(time.Second), time.Now())
	}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// Drop the producer's entire stdout. Resume can rely only on the original
// source and the journal left by the killed process.
func (p *checkpointTrace) send(ctx context.Context) error {
	f, err := os.Open(p.path)
	if err != nil {
		return err
	}
	defer f.Close()
	in := bufio.NewReaderSize(f, 2*maxBody)
	cmd := p.command(ctx, "ingest", "-source-id", p.source, "-window", strconv.Itoa(p.window), "-wait", p.dwell.String(), "-capacity-wait", "45s")
	if p.feed != nil {
		cmd.Args = append(cmd.Args, "-max-ahead", strconv.Itoa(p.feed.limit))
	}
	var samples bytes.Buffer
	if os.Getenv("LOAD_TIMINGS") == "1" {
		cmd.Args = append(cmd.Args, "-timings")
		cmd.Stderr = &samples
	}
	pipe, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	if err = cmd.Start(); err != nil {
		return err
	}
	for i := range p.rows {
		due := p.due(i)
		if err = waitUntil(ctx, due); err != nil {
			break
		}
		reached := time.Now()
		if err = p.feed.wait(ctx, i+1); err != nil {
			break
		}
		granted := time.Now()
		var line []byte
		if line, err = in.ReadSlice('\n'); err != nil {
			break
		}
		began := time.Now()
		if _, err = pipe.Write(line); err != nil {
			break
		}
		p.offers[i].record(due, reached, granted, began, time.Now())
	}
	pipe.Close()
	exit := cmd.Wait()
	if cmd.Stderr != nil && p.sampleErr == nil && (exit == nil || cmd.ProcessState.ExitCode() == -1) {
		p.sampleErr = p.writes.add(samples.Bytes())
	}
	if exit != nil {
		return exit
	}
	return err
}

func capacityTimeout(err error) bool {
	var exit *exec.ExitError
	return errors.Is(err, errFeedStalled) || (errors.As(err, &exit) && exit.ExitCode() == 75)
}

func (p *checkpointTrace) produce(ctx context.Context, killAt time.Duration) error {
	if p.peer%2 == 0 {
		deadline := p.started.Add(killAt)
		child, cancel := context.WithDeadline(ctx, deadline)
		err := p.send(child)
		expired := child.Err() == context.DeadlineExceeded
		cancel()
		var exit *exec.ExitError
		if !expired || !errors.As(err, &exit) || exit.ExitCode() != -1 {
			return errors.New("producer interruption not verified")
		}
		raw, err := p.command(ctx, "checkpoint").Output()
		if err != nil {
			return err
		}
		var mark sourceStatus
		if json.Unmarshal(raw, &mark) != nil || mark.Source != p.source || mark.Lines == 0 || mark.Lines >= int64(p.rows) {
			return errors.New("expected a partial checkpoint after interruption")
		}
		p.restarts++
		if err = waitUntil(ctx, deadline.Add(time.Second)); err != nil {
			return err
		}
	}
	err := p.send(ctx)
	if capacityTimeout(err) {
		// Audit a second pass without turning a missed capacity deadline green.
		p.timeouts++
		return p.send(ctx)
	}
	return err
}

func (d *service) retainedSources(t *testing.T, p stage, messages io.Reader) []*checkpointTrace {
	t.Helper()
	dwell := loadGroupWait(t)
	sources := make([]*checkpointTrace, participants)
	files := make([]*os.File, participants)
	for i := range sources {
		file, err := os.CreateTemp(d.storage.source, "source-*")
		check(t, err)
		t.Cleanup(func() { _ = file.Close() })
		files[i] = file
		sources[i] = &checkpointTrace{peer: i, window: 4, dwell: dwell, rate: p.rate, source: uuid(5000 + i), path: file.Name(), queue: filepath.Join(d.storage.senders, fmt.Sprintf("queue-%d", i)), binary: d.binary}
	}
	reader := bufio.NewReaderSize(messages, maxBody+1)
	for i := range p.rate * p.seconds {
		line, err := reader.ReadSlice('\n')
		check(t, err)
		peer := i % participants
		check(t, json.NewEncoder(files[peer]).Encode(evidence{uuid(i + 1), line[:len(line)-1]}))
		sources[peer].rows++
	}
	if _, err := reader.Peek(1); err != io.EOF {
		t.Fatal("unexpected source suffix")
	}
	for i, f := range files {
		check(t, f.Sync())
		_, err := f.Seek(0, io.SeekStart)
		check(t, err)
		hash := sha256.New()
		s := sources[i]
		s.bytes, err = io.Copy(hash, f)
		check(t, err)
		s.digest = hex.EncodeToString(hash.Sum(nil))
		s.accepted = make([]time.Duration, s.rows)
		s.complete = make([]time.Duration, s.rows)
		s.offers = make([]sourceOffer, s.rows)
		check(t, f.Close())
	}
	check(t, syncDir(d.storage.source))
	return sources
}

type sourceBacklog struct {
	Peak       int     `json:"peak"`
	Remaining  int     `json:"at_end_of_arrivals"`
	DrainMS    int64   `json:"drain_ms"`
	FloorP99MS float64 `json:"floor_p99_ms"`
}

// Subtract each observed row independently. A gap at one sender must
// not make every later receipt at another sender disappear.
func observedBacklog(p stage, deltas []time.Duration) sourceBacklog {
	observations := make([]int, p.seconds+1)
	var last time.Duration
	for i, lag := range deltas {
		at := time.Duration(i)*time.Second/time.Duration(p.rate) + lag
		last = max(last, at)
		// A completion exactly on the boundary counts for the elapsed
		// second only if its arrival was already in that sample.
		second := max(i/p.rate+1, int((at+time.Second-1)/time.Second))
		if second <= p.seconds {
			observations[second]++
		}
	}
	var report sourceBacklog
	for _, completed := range observations[1:] {
		report.Remaining += p.rate - completed
		report.Peak = max(report.Peak, report.Remaining)
	}
	report.DrainMS = max(0, last-time.Duration(p.seconds)*time.Second).Milliseconds()
	report.FloorP99MS = backlogFloor(len(deltas), report.Peak, p.rate)
	return report
}

type recoverySamples struct {
	firstWindow, lastLate, caughtUp, peak int
}

// Require a complete 15-second interval back within five seconds of the
// arrival schedule. Late draining alone cannot satisfy this check.
func recoveryProgress(p stage, complete []time.Duration, after int) recoverySamples {
	var r recoverySamples
	var through, stable int
	for second := 1; second <= p.seconds; second++ {
		now := time.Duration(second) * time.Second
		for through < second*p.rate && time.Duration(through)*time.Second/time.Duration(p.rate)+complete[through] <= now {
			through++
		}
		r.peak = max(r.peak, second*p.rate-through)
		if second <= after {
			continue
		}
		if through < (second-5)*p.rate {
			r.lastLate = second
			stable = 0
			continue
		}
		stable++
		if stable == 15 && r.firstWindow == 0 {
			r.firstWindow = second
		}
	}
	if stable >= 15 {
		r.caughtUp = r.firstWindow
	}
	return r
}

func TestCatchUpBeforeArrivalsEnd(t *testing.T) {
	p := stage{"checkpoint", 40, 2}
	done := make([]time.Duration, 80)
	done[0] = 23 * time.Second
	if r := recoveryProgress(p, done, 15); r.caughtUp != 37 || r.peak != 44 {
		t.Fatal(r)
	}
	done[60] = 20 * time.Second
	if recoveryProgress(p, done, 15).caughtUp != 0 {
		t.Fatal("credited a second backlog before drain")
	}
}

func TestRecoveryChecksOlderArrivalsInTheFinalWindow(t *testing.T) {
	p := stage{"checkpoint", 40, 2}
	done := make([]time.Duration, 80)
	// Due at 24 s, this line is outside the final 15 s of arrivals.
	// It blocks the sample at 30 s and clears exactly at 31 s.
	done[48] = 7 * time.Second
	if r := recoveryProgress(p, done, 8); r.firstWindow != 23 || r.lastLate != 30 || r.caughtUp != 0 {
		t.Fatal("missed regression after the first complete window", r)
	}
	done[48] = 6 * time.Second
	if r := recoveryProgress(p, done, 8); r.lastLate != 0 || r.caughtUp != 23 {
		t.Fatal("charged an on-time sample", r)
	}
}

// Change only the preference order. Both gateways keep the same HTTP
// origin, certificate checks, failure rotation and retry budgets.
func checkpointRoutes(policy string, peer int, first, second string) (string, error) {
	switch policy {
	case "", "split":
		if peer%2 == 1 {
			first, second = second, first
		}
	case "shared":
	default:
		return "", errors.New("expected LOAD_ROUTE_POLICY=split or shared")
	}
	return first + "," + second, nil
}

func (d *service) measureCheckpoints(t *testing.T, p stage, ids []string, messages io.Reader, mode string) {
	t.Helper()
	modeFlag := os.Getenv("LOAD_RECEIPT_CHECKPOINT")
	if modeFlag != "" && modeFlag != "1" && modeFlag != "0" {
		t.Fatal("expected LOAD_RECEIPT_CHECKPOINT=0 or 1")
	}
	stream := os.Getenv("LOAD_CHECKPOINT_STREAM")
	if stream != "" && stream != "0" && (stream != "1" || modeFlag != "1") {
		t.Fatal("LOAD_CHECKPOINT_STREAM=1 requires LOAD_RECEIPT_CHECKPOINT=1")
	}
	flushAfter := defaultFlushAfter
	if raw := os.Getenv("LOAD_FLUSH_AFTER"); raw != "" {
		var err error
		flushAfter, err = time.ParseDuration(raw)
		if err != nil || !validFlushAfter(flushAfter) {
			t.Fatal("expected LOAD_FLUSH_AFTER from 1ms to 1s")
		}
	}
	policy := os.Getenv("LOAD_ROUTE_POLICY")
	if policy != "" && d.lab == nil {
		t.Fatal("LOAD_ROUTE_POLICY requires two gateways")
	}
	if policy == "" {
		policy = "split"
	}
	sources := d.retainedSources(t, p, messages)
	senders := make([]*loadSender, len(ids))
	for i, dir := range ids {
		src := sources[i]
		src.fold = modeFlag == "1"
		if stream == "1" {
			src.events = make(chan checkpointPageResult, checkpointPage)
		}
		window, err := newFeedWindow(os.Getenv("LOAD_MAX_AHEAD"))
		check(t, err)
		src.feed = window
		ahead := 0
		if window != nil {
			ahead = window.limit
		}
		n, hz, err := checkpointLimits(os.Getenv("LOAD_INGEST_WINDOW"), os.Getenv("LOAD_SENDER_RATE"), ahead)
		check(t, err)
		src.window = n
		init := src.command(t.Context(), "init", "-source-id", src.source, "-grouped", "-identity", dir, "-to", "https://"+d.addr)
		if d.storage.volume == "isolated" {
			init.Args = append(init.Args, "-separate-from", d.storage.source)
		}
		check(t, init.Run())
		box, err := openBox(src.queue)
		check(t, err)
		if d.storage.volume == "isolated" && (box.volumes == nil || !box.storageCurrent()) {
			t.Fatal("missing queue placement guard")
		}
		s := &loadSender{events: src.events, dir: dir, box: box, fold: src.fold, flushAfter: flushAfter, slow: true, plan: sourcePlan{Ceiling: hz}}
		if d.lab != nil {
			s.addresses, err = checkpointRoutes(policy, i, d.addr, d.lab.other.addr)
			check(t, err)
		}
		s.start(t, d)
		senders[i] = s
		t.Cleanup(func() { s.stop(t, true) })
	}
	start := loadStart(t)
	if d.lab != nil && os.Getenv("LOAD_TIMINGS") == "1" {
		d.lab.change(t, "sample")
	}
	resumed, expired := d.exerciseSources(t, p, sources, senders, start)
	for _, s := range senders {
		s.stop(t, expired)
	}
	d.stop(t, false)
	if d.lab != nil {
		d.lab.other.stop(t, false)
	}
	if expired {
		d.auditInterruption(t, p, sources, senders, start)
		return
	}
	d.auditSources(t, p, mode, sources, senders, start, resumed)
}

func (d *service) exerciseSources(t *testing.T, p stage, sources []*checkpointTrace, senders []*loadSender, start time.Time) (int, bool) {
	t.Helper()
	ctx, cancel := context.WithDeadline(t.Context(), start.Add(time.Duration(p.seconds+120)*time.Second))
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
		if t.Failed() {
			var enqueued, confirmed int64
			for _, src := range sources {
				enqueued += src.last.Lines
				confirmed += src.last.Confirmed
			}
			t.Logf("last observed source prefixes before abort: %d queued, %d confirmed", enqueued, confirmed)
		}
	}()
	killAt, restore := 36, 45
	switch p.name {
	case "checkpoint-smoke":
		killAt, restore = 3, 4
	case "checkpoint-cutover":
		killAt, restore = 84, 220
	}
	failures := make(chan error, len(sources)*2)
	launch := func(peer int, role string, run func() error) {
		workers.Go(func() {
			if err := run(); err != nil {
				failures <- fmt.Errorf("source %d %s: %w", peer, role, err)
				cancel()
			}
		})
	}
	for _, src := range sources {
		src.started = start
		launch(src.peer, "producer", func() error { return src.produce(ctx, time.Duration(killAt)*time.Second) })
		launch(src.peer, "observer", func() error { return src.poll(ctx) })
	}
	events := map[int]string{restore - 15: "senders_down", restore: "senders_up"}
	if p.name == "checkpoint-smoke" {
		events = map[int]string{2: "senders_down", 4: "senders_up"}
	}
	if p.name == "checkpoint-cutover" {
		events = interventions("cutover")
	}
	var resumed int
	for at := range p.seconds {
		if waitUntil(ctx, start.Add(time.Duration(at)*time.Second)) != nil {
			break
		}
		action := events[at]
		if action == "" {
			continue
		}
		if d.lab != nil {
			d.lab.intervene(t, d, senders, action, start)
			if action == "fence" {
				d.lab.intervene(t, d, senders, "promote", start)
			}
		} else {
			for _, s := range senders {
				if action == "senders_down" {
					s.stop(t, true)
				} else {
					s.start(t, d)
				}
			}
		}
		if at == restore {
			resumed = int(time.Since(start).Seconds()) + 1
		}
	}
	workers.Wait()
	close(failures)
	var first error
	for err := range failures {
		if first == nil {
			first = err
		}
		t.Error(err)
	}
	if resumed == 0 {
		t.Fatal("missing restoration event")
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Error("source drain deadline exceeded")
		return resumed, true
	}
	// A second capacity timeout cancels the other producers. Keep the
	// original failure and audit only after the route has been restored.
	if capacityTimeout(first) && t.Context().Err() == nil {
		return resumed, true
	}
	check(t, ctx.Err())
	return resumed, false
}

// The fenced candidate can already hold a receipt a sender has never
// seen. Match it to the final journal by value. Report only aggregate counts.
type candidateAudit struct {
	remaining   map[string]bool
	Attempts    int `json:"attempts"`
	Deliveries  int `json:"deliveries"`
	OnCandidate int `json:"on_candidate"`
	Created     int `json:"created"`
	Replayed    int `json:"replayed"`
}

func (a *candidateAudit) observe(e entry) error {
	present := a.remaining[e.Receipt]
	delete(a.remaining, e.Receipt)
	if e.Unavailable == 0 {
		return nil
	}
	switch e.Code {
	case 201:
		a.Created++
	case 200:
		a.Replayed++
	default:
		return errors.New("unverified delivery after a 503")
	}
	a.Attempts += e.Unavailable
	a.Deliveries++
	if present {
		a.OnCandidate++
	}
	return nil
}

func (a *candidateAudit) complete() error {
	if len(a.remaining) != 0 {
		return errors.New("candidate receipt missing from final journals")
	}
	return nil
}

func (d *service) auditSources(t *testing.T, p stage, mode string, sources []*checkpointTrace, senders []*loadSender, start time.Time, resumed int) {
	t.Helper()
	count := p.seconds * p.rate
	accepted, complete, reply := make([]time.Duration, count), make([]time.Duration, count), make([]time.Duration, count)
	answers := make([]string, count)
	clocks := make([]deliveryClock, count)
	var restarts, timeouts int
	var folded, saves int64
	var timingErr error
	var earlyStamps int
	var feedPeak, stalls int
	var longest time.Duration
	var cutover candidateAudit
	if p.name == "checkpoint-cutover" {
		if d.lab == nil || len(d.lab.candidateReceipts) == 0 {
			t.Fatal("missing fenced candidate receipts")
		}
		cutover.remaining = d.lab.candidateReceipts
	}
	for _, src := range sources {
		if w := src.feed; w != nil {
			feedPeak = max(feedPeak, w.peak)
			stalls += w.stalls
			longest = max(longest, w.longest)
		}
		folded += src.folded
		saves += src.saves
		restarts += src.restarts
		timeouts += src.timeouts
		if src.sampleErr != nil && timingErr == nil {
			timingErr = src.sampleErr
		}
		if src.last.Confirmed != int64(src.rows) {
			t.Fatal("incomplete checkpoint")
		}
		check(t, senders[src.peer].box.groupTx(false, func(j journal) error {
			for n := range src.rows {
				i := n*participants + src.peer
				e, err := j.current(uuid(i + 1))
				if err != nil || e.State != "confirmed" || e.SourceLine != int64(n+1) || e.ReceivedAt == 0 {
					return errBox
				}
				if cutover.remaining != nil {
					if err := cutover.observe(e); err != nil {
						return err
					}
				}
				answers[i] = e.Receipt
				accepted[i], complete[i] = src.accepted[n], src.complete[n]
				clocks[i], err = src.offers[n].delivery(e, complete[i])
				if err == nil {
					clocks[i].offer.blocked, err = src.windowDelay(n, clocks[i].offer)
				}
				if err != nil && timingErr == nil {
					timingErr = fmt.Errorf("source %d line %d: %w", src.peer, n+1, err)
				}
				reply[i] = clocks[i].reply
				if accepted[i] > complete[i] && timingErr == nil {
					timingErr = errors.New("checkpoint observed before enqueue")
				}
				if time.UnixMilli(e.Created).Sub(src.due(n)) <= -time.Millisecond {
					earlyStamps++
				}
			}
			return nil
		}))
	}
	if restarts != participants/2 {
		t.Fatal("missing producer interruption")
	}
	checks := checkIndex(t, d.site, answers)
	progress := recoveryProgress(p, complete, resumed)
	result := map[string]any{"profile": p.name, "journal": mode, "rate": p.rate, "seconds": p.seconds, "scheduled": count, "checks": checks,
		"excluded_writer_roots": len(d.storage.exclusions),
		"ingest_window":         sources[0].window, "sender_rate": senders[0].plan.Ceiling, "flush_after": senders[0].flushAfter.String(),
		"alternate_volume": d.storage.volume, "source_on_alternate_volume": os.Getenv("LAB_SOURCE_ROOT") != "",
		"producer_restarts": restarts, "capacity_timeouts": timeouts, "resume_s": resumed, "caught_up_s": progress.caughtUp, "peak_prefix_lag": progress.peak,
		"first_window_s": progress.firstWindow, "last_late_s": progress.lastLate,
		"enqueue_backlog": observedBacklog(p, accepted), "confirmation_backlog": observedBacklog(p, complete),
		"observed_enqueue_p99_ms":      percentile(accepted, .99),
		"observed_confirmation_p99_ms": percentile(complete, .99), "last_15s_p99_ms": percentile(complete[max(0, count-15*p.rate):], .99)}
	if d.lab != nil {
		t.Logf("verified %d source receipts against the receiver, checking replica tables", count)
		d.lab.checkReplica(t, count, result)
		result["events"] = d.lab.events
		if p.name == "checkpoint-cutover" {
			if d.lab.blockedStarts != 4 {
				t.Fatal("missing old writer restart checks")
			}
			for _, k := range []string{"isolated_live_writer", "promotion_veto", "external_fence", "wal", "ack"} {
				if d.lab.partitionChecks[k] != 1 {
					t.Fatal("missing partition check", k)
				}
			}
			if (d.lab.planned && d.lab.partitionChecks["wal_drained"] != 1) || (!d.lab.planned && d.lab.partitionChecks["wal_drained"] != 0) {
				t.Fatal("unexpected WAL handoff count")
			}
			checks := d.lab.partitionChecks
			if (d.lab.rejoin && checks["rejoin_checks"] != 1) || (!d.lab.rejoin && checks["rejoin_checks"] != 0) {
				t.Fatal("unexpected replication recovery check")
			}
			if checks["rejoin_bytes"] < 0 || checks["wal_rejoined"] < 0 || checks["wal_rejoined"] > 1 ||
				(checks["rejoin_bytes"] > 0) != (checks["wal_rejoined"] == 1) || (!d.lab.rejoin && checks["wal_rejoined"] != 0) {
				t.Fatal("unverified replication recovery")
			}
			check(t, cutover.complete())
			result["resolved_503"] = cutover
			result["planned_handoff"] = d.lab.planned
			result["drained_watches"] = d.lab.drain
			result["partition_checks"] = d.lab.partitionChecks
			result["confirmed_before_promotion"] = d.lab.confirmed
			result["rows_before_promotion"] = d.lab.prePromotion
			result["blocked_old_writer_starts"] = d.lab.blockedStarts
		}
	}
	// A timing error invalidates the measurements. Finish checking the
	// receipts and replicas before failing, without publishing bad timings.
	if timingErr != nil {
		t.Fatalf("verified %d receipts (replica rows=%v), invalid timing: %v", count, result["replica_rows"], timingErr)
	}
	result["reply_backlog"] = observedBacklog(p, reply)
	result["receipt_p99_ms"] = percentile(reply, .99)
	result["early_journal_stamps"] = earlyStamps
	if w := sources[0].feed; w != nil {
		result["source_window"] = map[string]int64{"limit": int64(w.limit), "peak": int64(feedPeak), "waits": int64(stalls), "longest_wait_ms": longest.Milliseconds()}
	}
	if os.Getenv("LOAD_TIMINGS") == "1" {
		var missing int
		for _, src := range sources {
			n, err := src.auditProducer()
			if err != nil {
				t.Errorf("source %d: %v", src.peer, err)
			}
			missing += n
		}
		result["producer_rows_without_timing"] = missing
		phases := phaseSummary(t, senders, start, p.seconds)
		result["receipt_checkpoint"] = sources[0].fold
		result["checkpoint_stream"] = sources[0].events != nil
		result["ingest_wait"] = sources[0].dwell.String()
		if d.lab != nil {
			if len(senders[0].addresses) == 0 {
				t.Fatal("missing routes")
			}
			policy := "split"
			if senders[0].addresses == senders[1].addresses {
				policy = "shared"
			}
			result["route_policy"] = policy
		}
		result["lines_advanced_by_sender"] = folded
		result["checkpoint_poll_writes"] = saves
		result["slowest_confirmations"] = checkpointTail(complete, clocks)
		result["arrivals_5s"] = arrivalTail(p.rate, complete)
		result["source_5s"] = checkpointFlow(p.rate, clocks, complete)
		result["producer_5s"] = producerWindows(sources, start)
		if dwell := os.Getenv("LOAD_COMMIT_WAIT"); dwell != "" {
			v, err := time.ParseDuration(dwell)
			check(t, err)
			result["receiver_wait_us"] = v.Microseconds()
		}
		result["attempts"] = phases["post"].(map[string]any)["outcomes"]
		result["sender_timings"] = phases
		d.handlerReport(t, start, result)
	}
	report, err := json.Marshal(result)
	check(t, err)
	fmt.Printf("CHECKPOINT %s\n", report)
	if timeouts > 0 {
		t.Error("producer capacity deadline exceeded before replay")
	}
	if p.name != "checkpoint-smoke" && progress.caughtUp == 0 {
		t.Error("source did not catch up during arrivals")
	}
}

func TestObservedBacklogCountsIndividualReviews(t *testing.T) {
	// A later source can be fully confirmed while the first source stalls.
	p := stage{"checkpoint", 3, 2}
	reply := []time.Duration{5 * time.Second, time.Second, time.Second, time.Second, time.Second, time.Second}
	state := observedBacklog(p, reply)
	if state.Peak != 2 || state.Remaining != 2 || state.DrainMS != 2000 {
		t.Fatal("counted the blocked global prefix as individual reviews", state)
	}
}

func TestObservedBacklogBoundsTheFullSchedule(t *testing.T) {
	// Four unfinished reviews at the first sample. Two can fall above
	// p99 across all 200 arrivals. The others span at least one interval.
	p := stage{"checkpoint", 10, 20}
	lag := make([]time.Duration, p.seconds*p.rate)
	for _, i := range []int{0, 4, 17, 19} {
		lag[i] = 2 * time.Second
	}
	state := observedBacklog(p, lag)
	if state.Peak != 4 || state.Remaining != 0 || state.FloorP99MS != 50 {
		t.Fatal("lost the lower bound after recovery", state)
	}
}

func TestPollDistinguishesReceiptAndObserverWrites(t *testing.T) {
	p := checkpointTrace{source: uuid(1), started: time.Now().Add(-time.Minute), rate: 16, rows: 4, accepted: make([]time.Duration, 4), complete: make([]time.Duration, 4)}
	page := checkpointPageResult{sourceStatus{sourcePrefix{Source: p.source, Lines: 4}, 3}, 2, false}
	if err := p.observePage(page, time.Now()); err == nil {
		t.Fatal("accepted a second checkpoint writer without opting in")
	}
	p.fold = true
	check(t, p.observePage(page, time.Now()))
	if p.folded != 2 || p.saves != 1 {
		t.Fatal("lost advancement", p.folded, p.saves)
	}
	page.After = 1
	if p.observePage(page, time.Now()) == nil {
		t.Fatal("accepted rollback")
	}
	page.After = 4
	if p.observePage(page, time.Now()) == nil {
		t.Fatal("accepted anchor beyond end")
	}
	page.After = 3
	check(t, p.observePage(page, time.Now()))
	if p.folded != 2 || p.saves != 1 {
		t.Fatal("idle poll counted a commit")
	}
}

func TestSlowestSourceUsesFirstSuccessfulHandoff(t *testing.T) {
	f := sourceOffer{}
	due := time.Unix(1000, 0)
	f.record(due, due, due, due.Add(2*time.Second), due.Add(3*time.Second))
	f.record(due, due, due, due.Add(4*time.Second), due.Add(5*time.Second))
	clocks := []deliveryClock{{created: 6 * time.Second, offer: f}, {created: 2500 * time.Millisecond, offer: f}}
	m := checkpointTail([]time.Duration{8 * time.Second, 7 * time.Second}, clocks)
	if m["before_pipe_mean_ms"] != 2000 || m["pipe_write_mean_ms"] != 1000 || m["after_pipe_mean_ms"] != 3000 || m["pipe_overlaps"] != 0 {
		t.Fatal(m)
	}
	m = checkpointTail([]time.Duration{7 * time.Second, 8 * time.Second}, clocks)
	if m["before_pipe_mean_ms"] != 2000 || m["pipe_write_mean_ms"] != 500 || m["after_pipe_mean_ms"] != 0 || m["pipe_overlaps"] != 1 {
		t.Fatal(m)
	}
}

func TestJournalClockAnchorsToProducerHandoff(t *testing.T) {
	// The line was offered 50 us late on the monotonic clock. After a
	// 300 us wall clock correction the journal rounds into the prior ms.
	due := time.Unix(1000, 0)
	sent := due.Add(-250 * time.Microsecond)
	e := entry{Created: sent.Add(100 * time.Microsecond).UnixMilli(), ReceivedAt: sent.Add(10 * time.Millisecond).UnixMicro(), FinalAttemptUS: 5000}
	if time.UnixMilli(e.Created).Sub(due) != -time.Millisecond {
		t.Fatal("fixture did not cross the timestamp boundary")
	}
	offer := sourceOffer{start: 50 * time.Microsecond, end: 60 * time.Microsecond, wall: sent}
	c, err := offer.delivery(e, 20*time.Millisecond)
	check(t, err)
	if c.created != offer.start || c.reply != 10050*time.Microsecond || c.final != 5*time.Millisecond {
		t.Fatal("changed the arrival clock", c)
	}
	for _, change := range []func(*entry){
		func(r *entry) { r.Created-- },
		func(r *entry) { r.FinalAttemptUS = 0 },
		func(r *entry) { r.FinalAttemptUS = 11000 },
		func(r *entry) { r.ReceivedAt += 10000 },
	} {
		bad := e
		change(&bad)
		if _, err := offer.delivery(bad, 20*time.Millisecond); err == nil {
			t.Fatal("accepted invalid journal time")
		}
	}
}

func TestCandidateAuditResolvesUnavailableDeliveries(t *testing.T) {
	a := candidateAudit{remaining: map[string]bool{"saved": true, "uncertain": true}}
	check(t, a.observe(entry{Receipt: "saved", Code: 201}))
	if a.complete() == nil {
		t.Fatal("lost an unacknowledged candidate receipt")
	}
	check(t, a.observe(entry{Receipt: "uncertain", Code: 200, Unavailable: 2}))
	check(t, a.observe(entry{Receipt: "later", Code: 201, Unavailable: 1}))
	check(t, a.observe(entry{Receipt: "retried", Code: 200, Unavailable: 1}))
	check(t, a.complete())
	if a.Attempts != 4 || a.Deliveries != 3 || a.OnCandidate != 1 || a.Created != 1 || a.Replayed != 2 {
		t.Fatal(a)
	}
	if a.observe(entry{Receipt: "refused", Code: 503, Unavailable: 1}) == nil {
		t.Fatal("refusal counted as a receipt")
	}
}
