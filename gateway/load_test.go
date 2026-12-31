package main

// The load driver can only target the disposable loopback service it starts.
import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const participants = 16

type stage struct {
	name          string
	seconds, rate int
}

func constrained(mode string) bool { return mode == "pressure" || mode == "pressure-long" }

func schedule(mode string) []stage {
	switch mode {
	case "checkpoint-smoke", "checkpoint", "checkpoint-cutover", "outbox", "contention", "pressure", "pressure-long",
		"handoff", "endurance", "paired", "startup", "partition", "cutover", "outage", "outage-cutover":
		rate, minimum := 160, 1
		if checkpointProfile(mode) {
			rate, minimum = 48, participants
		}
		if raw, ok := os.LookupEnv("OUTBOX_RATE"); ok {
			value, err := strconv.Atoi(raw)
			if err != nil || value < minimum || value > 160 {
				return nil
			}
			rate = value
		}
		seconds := 60
		switch mode {
		case "checkpoint-smoke":
			seconds = 8
		case "checkpoint", "pressure-long":
			seconds = 150
		case "startup":
			seconds = 15
		case "paired":
			seconds = 120
		case "outage", "outage-cutover":
			seconds = 45
		case "endurance", "partition", "cutover", "checkpoint-cutover":
			seconds = 300
		}
		return []stage{{mode, seconds, rate}}
	case "smoke":
		return []stage{{"smoke", 3, 15}}
	case "durable-faults":
		return []stage{{mode, 35, 32}}
	case "faults":
		return []stage{{"crash", 12, 32}, {"writer_lock", 15, 32}, {"recovery", 8, 32}}
	case "soak":
		return []stage{
			{"sustained", 90, 80}, {"crash", 20, 32}, {"writer_lock", 20, 32},
			{"rotate", 20, 80}, {"surge", 15, 200}, {"drain", 15, 12}, {"sustained_end", 120, 80},
		}
	case "churn":
		return []stage{{"fresh_tls", 10, 80}, {"fresh_tls_peak", 10, 160}}
	case "backlog":
		return []stage{{"overload", 6, 500}}
	case "pause":
		return []stage{{"paused", 12, 80}}
	case "probe":
		return []stage{
			{"warm", 10, 12}, {"steady", 10, 36}, {"busy", 10, 80},
			{"peak", 10, 160}, {"recovery", 10, 12},
		}
	}
	return nil
}

type service struct {
	storage      loadStorage
	binary, addr string
	site         *site
	cmd          *exec.Cmd
	exited       chan struct{}
	exitErr      error
	lock         *exec.Cmd
	lockOutput   bytes.Buffer
	lockFailed   bool
	newPin       string
	lab          *failoverLab
	responses    handlerLog
}

func commitGroups(raw string) (bool, error) {
	switch raw {
	case "1":
		return true, nil
	case "", "0":
		return false, nil
	default:
		return false, fmt.Errorf("expected LOAD_COMMIT_GROUPS=0 or 1")
	}
}

func (d *service) start(t *testing.T) {
	t.Helper()
	d.startAttempt(t, true)
}

func retryStart(stage string) bool {
	switch stage {
	case "preflight database_connection", "preflight database_connect_timeout", "preflight database_starting",
		"preflight statement_cancelled", "preflight lock_timeout", "preflight worker_timeout":
		return true
	}
	return false
}

func (d *service) startAttempt(t *testing.T, first bool) {
	t.Helper()
	s := d.site
	cmd := exec.CommandContext(t.Context(), d.binary, "serve", "-identity", s.serverDir,
		"-listen", d.addr, "-state", s.state, "-python", s.g.backend.python)
	if !d.storage.exclusions.current() {
		t.Fatal("writer placement changed before restart")
	}
	for _, g := range d.storage.exclusions {
		cmd.Args = append(cmd.Args, "-separate-from", g.other)
	}
	if d.lab == nil && (d.storage.volume == "writer" || d.storage.volume == "all" || d.storage.volume == "isolated") {
		cmd.Args = append(cmd.Args, "-separate-from", d.storage.source)
		if d.storage.volume == "isolated" {
			cmd.Args = append(cmd.Args, "-separate-from", d.storage.senders)
		}
	}
	cmd.Env = []string{"GOMAXPROCS=4"}
	if os.Getenv("GATEWAY_LOAD") == "contention" {
		cmd.Env = []string{"GOMAXPROCS=1"}
	}
	groups, err := commitGroups(os.Getenv("LOAD_COMMIT_GROUPS"))
	check(t, err)
	if groups {
		cmd.Args = append(cmd.Args, "-commit-groups")
	}
	if os.Getenv("LOAD_JOURNAL") == "persist" {
		cmd.Args = append(cmd.Args, "-persist-journal")
	}
	if limit := os.Getenv("LOAD_COMMIT_LIMIT"); limit != "" {
		cmd.Args = append(cmd.Args, "-commit-limit", limit)
	}
	if dwell := os.Getenv("LOAD_COMMIT_WAIT"); dwell != "" {
		cmd.Args = append(cmd.Args, "-commit-wait", dwell)
	}
	if loadAdaptive(t) {
		cmd.Args = append(cmd.Args, "-adaptive-admission")
	}
	if wait := os.Getenv("LOAD_STORAGE_WAIT"); wait != "" {
		cmd.Args = append(cmd.Args, "-storage-wait", wait)
	}
	if delay := os.Getenv("LOAD_ADMISSION"); delay != "" {
		cmd.Args = append(cmd.Args, "-admission-wait", delay)
	}
	if warm := os.Getenv("LOAD_WARM"); warm != "" {
		cmd.Args = append(cmd.Args, "-warm-workers", warm)
	}
	if d.lab != nil || os.Getenv("LOAD_JOURNAL") == "replicated" || os.Getenv("LOAD_TIMINGS") == "1" {
		cmd.Stderr = &d.responses
	}
	check(t, cmd.Start())
	d.cmd = cmd
	done := make(chan struct{})
	d.exited = done
	go func() {
		d.exitErr = cmd.Wait()
		close(done)
	}()
	dialer := net.Dialer{Timeout: 100 * time.Millisecond}
	elapsed, err := awaitGateway(t.Context(), done, func(ctx context.Context) bool {
		c, err := dialer.DialContext(ctx, "tcp4", d.addr)
		if err != nil {
			return false
		}
		c.Close()
		return true
	})
	if err != nil {
		select {
		case <-done:
			d.cmd = nil
			stage := startupStage(d.responses.raw.String())
			failure := fmt.Errorf("gateway exited before readiness after %v (stage %s): %w", elapsed, stage, d.exitErr)
			if first && retryStart(stage) && t.Context().Err() == nil {
				// One fresh process may finish the receipt audit. The trial still fails.
				t.Log(failure)
				t.Cleanup(func() { t.Error(failure) })
				d.startAttempt(t, false)
				return
			}
			t.Fatal(failure)
		default:
			t.Fatalf("gateway not ready after %v: %v", elapsed, err)
		}
	}
	t.Logf("gateway ready after %v", elapsed)
	if elapsed > gatewayStartTarget {
		// Keep the original miss red, but let the receipt audit finish first.
		t.Cleanup(func() { t.Errorf("gateway startup exceeded %v: %v", gatewayStartTarget, elapsed) })
	}
}

// Never include process output in a test failure.
func startupStage(raw string) string {
	trimmed := strings.TrimSuffix(raw, "\n")
	line := trimmed[strings.LastIndexByte(trimmed, '\n')+1:]
	if cause, ok := strings.CutPrefix(line, "receiver preflight failed: "); ok {
		return "preflight " + preflightCause([]byte(cause))
	}
	switch line {
	case "receiver preflight failed":
		return "preflight"
	case "receiver warmup failed":
		return "warmup"
	case "unable to bind private listener":
		return "listen"
	default:
		return "unknown"
	}
}

const gatewayStartTarget = 5 * time.Second

// The preflight and worker warmup each have a nine-second budget.
// A slow restart still counts against every scheduled arrival.
func awaitGateway(parent context.Context, exited <-chan struct{}, probe func(context.Context) bool) (time.Duration, error) {
	start := time.Now()
	ctx, cancel := context.WithDeadline(parent, start.Add(2*workerBudget))
	defer cancel()
	for {
		select {
		case <-exited:
			return time.Since(start), fmt.Errorf("gateway exited")
		default:
		}
		if err := ctx.Err(); err != nil {
			return time.Since(start), err
		}
		if time.Since(start) >= 2*workerBudget {
			return time.Since(start), context.DeadlineExceeded
		}
		if probe(ctx) && ctx.Err() == nil && time.Since(start) < 2*workerBudget {
			return time.Since(start), nil
		}
		select {
		case <-exited:
			return time.Since(start), fmt.Errorf("gateway exited")
		case <-ctx.Done():
			return time.Since(start), ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (d *service) stop(t *testing.T, kill bool) {
	if d.cmd == nil {
		return
	}
	cmd := d.cmd
	d.cmd = nil
	if kill {
		check(t, cmd.Process.Kill())
		<-d.exited
		d.responses.discardPartial()
		return
	}
	check(t, cmd.Process.Signal(syscall.SIGTERM))
	<-d.exited
	check(t, d.exitErr)
}

func writerTiming(raw string, exit error) (int64, int64, error) {
	if exit != nil {
		return 0, 0, exit
	}
	var wait, held int64
	if _, err := fmt.Sscan(raw, &wait, &held); err != nil || len(strings.Fields(raw)) != 2 || wait < 0 || held < 5_000_000 {
		return 0, 0, fmt.Errorf("missing or incomplete writer lock")
	}
	return wait, held, nil
}

func (d *service) joinLock(t *testing.T) {
	t.Helper()
	if d.lock == nil {
		return
	}
	exit := d.lock.Wait()
	d.lock = nil
	wait, held, err := writerTiming(d.lockOutput.String(), exit)
	if err != nil {
		// The fault comparison is invalid. Still drain the queues and
		// reconcile every receipt, including any lost before the lock.
		d.lockFailed = true
		t.Errorf("writer lock injection failed: %v", err)
		return
	}
	t.Logf("writer lock acquisition %d us, held through release %d us", wait, held)
}

// Interrupt the process without stopping arrivals. The short readiness
// check on restart is charged to dispatch lag, not removed from latency.
func (d *service) fault(t *testing.T, p stage, tick int) {
	switch p.name {
	case "crash":
		if tick == 3*p.rate {
			d.stop(t, true)
		}
		if tick == 4*p.rate {
			d.start(t)
		}
	case "paused":
		if tick == p.rate {
			check(t, d.cmd.Process.Signal(syscall.SIGSTOP))
		}
		if tick == 7*p.rate {
			check(t, d.cmd.Process.Signal(syscall.SIGCONT))
		}
	case "writer_lock":
		if tick == 3*p.rate {
			cmd := exec.CommandContext(t.Context(), d.site.g.backend.python, "-I", "-B", "load/workload.py", "lock", d.site.state, "0", "0", d.site.source)
			cmd.Stdout = &d.lockOutput
			check(t, cmd.Start())
			d.lock = cmd
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
		}
		if tick == 11*p.rate && os.Getenv("GATEWAY_LOAD") == "contention" {
			d.joinLock(t)
		}
	case "rotate":
		if tick == 3*p.rate {
			d.newPin = d.site.servers.issue(t, d.site.serverDir, true, d.site.clients)
			check(t, d.cmd.Process.Signal(syscall.SIGHUP))
		}
		if tick == 5*p.rate {
			cfg, err := loadIdentity(d.site.clientDir, false)
			check(t, err)
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp4", d.addr, cfg)
			check(t, err)
			defer conn.Close()
			if fingerprint(conn.ConnectionState().PeerCertificates[0].Raw) != d.newPin {
				t.Fatal("rotation not observed")
			}
		}
	}
}

func helper(t *testing.T, s *site, op string, count int) []byte {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), s.g.backend.python, "-I", "-B", "load/workload.py",
		op, s.state, strconv.Itoa(count), strconv.Itoa(participants), s.source)
	data, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("workload %s: %s", op, data)
	}
	return data
}

func identitiesForTest(t *testing.T, s *site) []string {
	clients := make([]string, participants)
	for i := range clients {
		dir := filepath.Join(t.TempDir(), "partner")
		pin := s.clients.issue(t, dir, false, s.servers)
		grant := fmt.Sprintf(`{"partner":"%s","ledger":"load","site":"%s","item":"filter-12","unit":"box"}`, uuid(i+1000), uuid(i+2000))
		put(t, filepath.Join(s.state, "partners", pin+".json"), []byte(grant))
		clients[i] = dir
	}
	return clients
}

func uuid(n int) string { return fmt.Sprintf("00000000-0000-0000-0000-%012x", n) }

type deliverySample struct {
	receipt      string
	elapsed, lag time.Duration
	responses    []int
	discarded    int
	shed         bool
}

func (s *deliverySample) send(ctx context.Context, tr *http.Transport, base string, i int, data []byte, retries, loss bool) {
	wrapped := roundTrip(func(req *http.Request) (*http.Response, error) {
		resp, err := tr.RoundTrip(req)
		if err != nil {
			s.responses = append(s.responses, 0)
			return nil, err
		}
		s.responses = append(s.responses, resp.StatusCode)
		if loss && i%lossInterval == 0 && s.discarded == 0 && receiptStatus(resp.StatusCode) {
			s.discarded++
			resp.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return resp, nil
	})
	if retries {
		a, err := deliver(ctx, wrapped, base, uuid(i), data)
		if err == nil {
			s.receipt = a.Receipt
		}
	} else {
		r := post(ctx, wrapped, base+path, uuid(i), data)
		if r.err == nil {
			s.receipt = r.ack.Receipt
		}
	}
}

func percentile(values []time.Duration, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	// One sample index identifies the same review in every timing series.
	ordered := slices.Clone(values)
	slices.Sort(ordered)
	d := ordered[int(math.Ceil(q*float64(len(values))))-1]
	return math.Round(float64(d)/1e4) / 100
}

func summarize(samples []deliverySample) map[string]any {
	var success, all, lag []time.Duration
	var discarded, retries, shed, unattempted, uncertain, exhausted int
	counts := map[int]int{}
	perPeer := [participants]int{}
	for i, r := range samples {
		all = append(all, r.elapsed)
		lag = append(lag, r.lag)
		if r.receipt != "" {
			success = append(success, r.elapsed)
			perPeer[i%participants]++
		}
		for _, status := range r.responses {
			counts[status]++
		}
		switch {
		case r.shed:
			shed++
		case len(r.responses) == 0:
			unattempted++
		case r.receipt == "":
			uncertain++
			if len(r.responses) == maxAttempts {
				exhausted++
			}
		}
		retries += max(0, len(r.responses)-1)
		discarded += r.discarded
	}
	return map[string]any{
		"scheduled": len(samples), "ack": len(success), "responses": counts, "retries": retries,
		"client_shed": shed, "unattempted": unattempted,
		"attempted_unconfirmed": uncertain, "attempts_exhausted": exhausted,
		"discarded_replies": discarded, "dispatch_p99_ms": percentile(lag, .99),
		"ack_p50_ms": percentile(success, .50), "ack_p95_ms": percentile(success, .95),
		"ack_p99_ms": percentile(success, .99), "all_p99_ms": percentile(all, .99),
		"ack_min_peer": slices.Min(perPeer[:]), "ack_max_peer": slices.Max(perPeer[:]),
	}
}

func checkIndex(t *testing.T, s *site, replies []string) json.RawMessage {
	t.Helper()
	encoded, err := json.Marshal(replies)
	check(t, err)
	put(t, filepath.Join(s.source, "answers"), encoded)
	return json.RawMessage(helper(t, s, "verify", len(replies)))
}

// A separate offline reconciliation pass. Preserve the first-pass outcomes,
// restart the service, then retry only the unconfirmed IDs from the original
// file. The application is responsible for retaining this file in deployment.
func (d *service) replay(t *testing.T, clients []*http.Transport, messages *os.File, replies []string) map[string]any {
	t.Helper()
	_, err := messages.Seek(0, io.SeekStart)
	check(t, err)
	input := bufio.NewReaderSize(messages, 1<<20)
	d.start(t)
	start := time.Now()
	var next time.Time
	counts := map[int]int{}
	for i, reply := range replies {
		raw, err := input.ReadBytes('\n')
		check(t, err)
		if reply != "" {
			continue
		}
		time.Sleep(time.Until(next))
		next = time.Now().Add(12500 * time.Microsecond)
		var sample deliverySample
		sample.send(t.Context(), clients[i%participants], "https://"+d.addr, i+1, bytes.TrimSuffix(raw, []byte{'\n'}), true, false)
		if sample.receipt == "" {
			t.Fatal("retained batch could not be replayed")
		}
		for _, status := range sample.responses {
			checkResponse(t, status)
			counts[status]++
		}
		replies[i] = sample.receipt
	}
	elapsed := time.Since(start)
	d.stop(t, false)
	return map[string]any{"wall_s": math.Round(elapsed.Seconds()*100) / 100, "responses": counts,
		"checks": checkIndex(t, d.site, replies)}
}

func loadJournal(t *testing.T, s *site) string {
	t.Helper()
	switch os.Getenv("LOAD_JOURNAL") {
	case "", "delete":
		return "delete"
	case "persist":
		if os.Getenv("LOAD_COMMIT_GROUPS") != "1" {
			t.Fatal("persistent rollback journals require LOAD_COMMIT_GROUPS=1")
		}
		return "persist"
	case "postgres":
		// setup(t) creates a fresh, empty SQLite store in a t.TempDir().
		// fresh() creates a unique test database, never an existing ledger.
		py := s.g.backend.python
		cmd := exec.CommandContext(t.Context(), py, "-I", "-B", "-c",
			"import sys,json;sys.path.insert(0,'..');from tests.pgstore import fresh;print(json.dumps(fresh()))")
		data, err := cmd.Output()
		check(t, err)
		check(t, os.Remove(filepath.Join(s.state, "index.db")))
		put(t, filepath.Join(s.state, "postgres.json"), data)
		check(t, exec.CommandContext(t.Context(), py, "-I", "-B", "-m", "inventory_core.receiver", "init", s.state).Run())
		return "postgres"
	case "wal":
		cmd := exec.CommandContext(t.Context(), s.g.backend.python, "-I", "-B", "-m", "inventory_core.receiver", "enable-wal", s.state)
		check(t, cmd.Run())
		return "wal"
	default:
		t.Fatal("expected delete, persist, wal or postgres")
		return ""
	}
}

// An open-loop source offers every scheduled arrival, even when all
// previous attempts are still waiting for the receiver.
func (d *service) openLoop(t *testing.T, clients []*http.Transport, input *bufio.Reader, samples []deliverySample, stages []stage, mode string, start time.Time) (totalBytes, maxActive int) {
	t.Helper()
	base := "https://" + d.addr
	replay := mode == "backlog" || mode == "pause"
	done := make(chan struct{}, 256)
	var at, active int
	planned := start
	for _, p := range stages {
		for j := range p.rate * p.seconds {
			data, err := input.ReadBytes('\n')
			check(t, err)
			data = bytes.TrimSuffix(data, []byte{'\n'})
			totalBytes += len(data)
			when := planned.Add(time.Duration(j) * time.Second / time.Duration(p.rate))
			time.Sleep(time.Until(when))
			d.fault(t, p, j)
			for len(done) > 0 {
				<-done
				active--
			}
			i := at
			at++
			samples[i].lag = time.Since(when)
			if active >= cap(done) {
				samples[i].shed = true
				samples[i].elapsed = samples[i].lag
				continue
			}
			active++
			maxActive = max(active, maxActive)
			go func() {
				defer func() { done <- struct{}{} }()
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				retry := mode == "soak" || mode == "faults"
				client := clients[i%participants]
				if mode == "churn" {
					client = transport(client.TLSClientConfig.Clone())
					defer client.CloseIdleConnections()
				}
				samples[i].send(ctx, client, base, i+1, data, retry, retry || replay)
				samples[i].elapsed = time.Since(when)
			}()
		}
		planned = planned.Add(time.Duration(p.seconds) * time.Second)
		t.Logf("offered %s, %d outstanding", p.name, active)
	}
	for ; active > 0; active-- {
		<-done
	}
	return totalBytes, maxActive
}

func TestGatewayLoad(t *testing.T) {
	mode := os.Getenv("GATEWAY_LOAD")
	if mode == "" {
		t.Skip("set GATEWAY_LOAD for the isolated capacity test")
	}
	planned, err := plannedHandoff(mode, os.Getenv("LAB_WAL_HANDOFF"))
	check(t, err)
	drain, err := drainHandoff(planned, os.Getenv("LAB_DRAIN_HANDOFF"))
	check(t, err)
	rejoin, err := rejoinMode(mode, planned, os.Getenv("LAB_WAL_REJOIN"))
	check(t, err)
	window, err := submitWindow(mode, os.Getenv("LOAD_SUBMIT_WINDOW"))
	check(t, err)
	replay := mode == "backlog" || mode == "pause"
	stages := schedule(mode)
	if len(stages) == 0 && mode != "producers" {
		t.Fatal("unknown load profile")
	}
	storage := loadPaths(t, mode)
	s := setupAt(t, storage.writer)
	s.source = storage.source
	if installed := os.Getenv("LOAD_PYTHON"); installed != "" {
		if !filepath.IsAbs(installed) {
			t.Fatal("expected absolute interpreter")
		}
		s.g.backend.python = installed
	}
	var journal string
	var lab *failoverLab
	partition := partitioned(mode) || mode == "checkpoint-cutover"
	replicatedSource := checkpointProfile(mode) && os.Getenv("LOAD_JOURNAL") == "replicated"
	if partition || replicatedSource || constrained(mode) || mode == "handoff" || mode == "endurance" || mode == "paired" || mode == "startup" {
		if os.Getenv("LOAD_JOURNAL") != "replicated" {
			t.Fatal("expected disposable replicated cluster")
		}
		lab = prepareReplication(t, s, partition)
		lab.planned = planned
		lab.drain = drain
		lab.rejoin = rejoin
		journal = "replicated"
	} else {
		if os.Getenv("LAB_WAL_ROOT") != "" {
			t.Fatal("LAB_WAL_ROOT requires a replicated drill")
		}
		journal = loadJournal(t, s)
	}
	storage.exclusions, err = writerExclusions(s.state, journal, os.Getenv("LAB_WRITER_EXCLUDES"))
	check(t, err)
	identities := identitiesForTest(t, s)
	var count int
	if mode == "producers" {
		count = producerRows
	}
	for _, p := range stages {
		count += p.rate * p.seconds
	}
	helper(t, s, "generate", count)
	messages, err := os.Open(filepath.Join(s.source, "messages"))
	check(t, err)
	defer messages.Close()
	input := bufio.NewReaderSize(messages, 1<<20)

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	d := service{storage: storage, binary: filepath.Join(t.TempDir(), "gateway"), addr: ln.Addr().String(), site: s, lab: lab}
	check(t, ln.Close())
	check(t, exec.CommandContext(t.Context(), "go", "build", "-trimpath", "-o", d.binary, ".").Run())
	t.Cleanup(func() { d.stop(t, true) })
	d.start(t)
	if lab != nil {
		lab.startPeer(t, &d)
	}
	if checkpointProfile(mode) {
		d.measureCheckpoints(t, stages[0], identities, messages, journal)
		return
	}
	if mode == "producers" {
		d.measureProducers(t, identities, messages, journal)
		return
	}
	if mode == "outbox" || mode == "durable-faults" || mode == "contention" || lab != nil {
		d.measureOutboxes(t, stages[0], identities, messages, journal)
		return
	}
	clients := make([]*http.Transport, len(identities))
	for i, dir := range identities {
		clients[i] = sender(t, dir)
	}
	samples := make([]deliverySample, count)
	var totalBytes, maxActive int
	var offsets []int64
	if window > 0 {
		offsets, err = sourceOffsets(input, count)
		check(t, err)
	}
	start := loadStart(t)
	if window > 0 {
		totalBytes = int(offsets[count]) - count
		maxActive = d.windowed(t, clients, messages, offsets, samples, window, start)
	} else {
		totalBytes, maxActive = d.openLoop(t, clients, input, samples, stages, mode, start)
	}
	elapsed := time.Since(start)
	// Joining a delayed lock helper during the arrival loop would pause
	// the source, then release a burst of overdue submissions.
	d.joinLock(t)
	d.stop(t, false)
	replies := make([]string, count)
	for i, r := range samples {
		replies[i] = r.receipt
	}
	evidence := checkIndex(t, s, replies)
	summaries := []map[string]any{}
	pos := 0
	for _, p := range stages {
		end := pos + p.seconds*p.rate
		row := summarize(samples[pos:end])
		if p.seconds >= 60 {
			var periods []map[string]any
			for start := pos; start < end; start += 15 * p.rate {
				periods = append(periods, summarize(samples[start:min(start+15*p.rate, end)]))
			}
			row["windows_15s"] = periods
		}
		row["stage"], row["seconds"], row["rate"] = p.name, p.seconds, p.rate
		summaries = append(summaries, row)
		pos = end
	}
	report := map[string]any{"profile": mode, "alternate_volume": storage.volume, "journal": journal, "platform": runtime.GOOS + "/" + runtime.GOARCH,
		"go": runtime.Version(), "peers": participants, "wall_s": math.Round(elapsed.Seconds()*100) / 100,
		"submit_window": window, "max_outstanding": maxActive, "bytes": totalBytes, "checks": evidence,
		"stages": summaries, "total": summarize(samples)}
	if d.lockFailed {
		report["writer_lock_failed"] = true
	}
	if replay {
		report["replay"] = d.replay(t, clients, messages, replies)
	} else if mode == "faults" && slices.Contains(replies, "") {
		// Recovery is diagnostic. Keep the original failure visible even
		// if the receiver is too slow to finish the second audit.
		t.Log("before replay", report["total"], string(evidence))
		report["replay"] = d.replay(t, clients, messages, slices.Clone(replies))
	}
	raw, err := json.Marshal(report)
	check(t, err)
	fmt.Printf("MEASURED %s\n", raw)
	// Keep pressure probes useful beyond saturation, but never call a
	// recovery run successful if any client still needs manual replay.
	if mode != "probe" && mode != "churn" {
		var pending int
		for _, reply := range replies {
			if reply == "" {
				pending++
			}
		}
		if pending != 0 {
			t.Errorf("%d submissions unconfirmed in the required pass", pending)
		}
	}
	for i, sample := range samples {
		if mode == "faults" && (i+1)%lossInterval == 0 && sample.receipt != "" && sample.discarded != 1 {
			t.Errorf("missing reply loss for confirmed review %d", i+1)
		}
		for _, code := range sample.responses {
			checkResponse(t, code)
		}
	}
}

func checkResponse(t *testing.T, code int) {
	t.Helper()
	switch code {
	case 0, 200, 201, 429, 503:
	default:
		t.Fatalf("unexpected response %d", code)
	}
}

func TestLoadSeparatesShedAndUnconfirmed(t *testing.T) {
	samples := []deliverySample{
		{receipt: "ok", responses: []int{201}},
		{responses: []int{0, 429, 429, 429, 429, 429}},
		{responses: []int{201}, discarded: 1},
		{shed: true},
		{},
	}
	got := summarize(samples)
	for field, want := range map[string]int{
		"scheduled": 5, "ack": 1, "client_shed": 1, "unattempted": 1,
		"attempted_unconfirmed": 2, "attempts_exhausted": 1, "retries": 5,
	} {
		if got[field] != want {
			t.Errorf("%s = %v, want %d", field, got[field], want)
		}
	}
}

func TestLoadWriterLockEvidence(t *testing.T) {
	if _, _, err := writerTiming("0 5000000\n", io.ErrUnexpectedEOF); err == nil {
		t.Fatal("accepted timing from a failed helper")
	}
	for raw, ok := range map[string]bool{
		"0 5000000\n": true, "1122300 5000034\n": true,
		"": false, "0 4999999": false, "1 -5": false, "-1 5000000": false, "5 5000000 extra": false,
	} {
		_, _, err := writerTiming(raw, nil)
		if (err == nil) != ok {
			t.Errorf("lock timing %q: %v", raw, err)
		}
	}
}
