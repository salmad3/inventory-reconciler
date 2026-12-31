package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Timestamp complete lines on receipt from the child process. A stalled pipe
// can shift these observations later than the gateway's own decision.
type handlerLog struct {
	raw  bytes.Buffer
	ends []time.Time
}

func (l *handlerLog) Write(p []byte) (int, error) {
	now := time.Now()
	for range bytes.Count(p, []byte{'\n'}) {
		l.ends = append(l.ends, now)
	}
	return l.raw.Write(p)
}

func (l *handlerLog) discardPartial() {
	if b := l.raw.Bytes(); len(b) > 0 && b[len(b)-1] != '\n' {
		l.raw.Truncate(bytes.LastIndexByte(b, '\n') + 1)
	}
}

// A group reports lock timeouts on one delivery. Count its outcome once,
// independently of the HTTP status returned to the other group members.
type lockWindow struct {
	Waits       int `json:"waits"`
	Receipts    int `json:"receipts"`
	Unavailable int `json:"unavailable"`
	Other       int `json:"other"`
}

// Attribute complete records to five-second windows. Pass categories
// through the same allowlist used by the gateway itself.
func (l *handlerLog) windows(t *testing.T, start time.Time, bins map[int]map[string]int, locks map[int]lockWindow) {
	t.Helper()
	ends := l.ends
	for line := range strings.Lines(l.raw.String()) {
		if !strings.HasSuffix(line, "\n") {
			break
		}
		if len(ends) == 0 {
			t.Fatal("missing log timestamp")
		}
		at := ends[0]
		ends = ends[1:]
		_, fields, delivery := strings.Cut(line, "review delivery status=")
		if !delivery {
			continue
		}
		status, _, _ := strings.Cut(fields, " ")
		refused := status == "429" || status == "503"
		hasWaits := locks != nil && strings.Contains(fields, "_waits=")
		if !refused && !hasWaits {
			continue
		}
		if at.Before(start) {
			t.Fatal("delivery before scheduled arrivals")
		}
		slot := int(at.Sub(start)/(5*time.Second)) * 5
		if hasWaits {
			total := 0
			for _, n := range lockTimeouts(line) {
				total += n
			}
			if total < 1 || total > 8 {
				t.Fatal("invalid delivery lock counts")
			}
			w := locks[slot]
			w.Waits += total
			switch status {
			case "200", "201":
				w.Receipts++
			case "503":
				w.Unavailable++
			default:
				w.Other++
			}
			locks[slot] = w
		}
		if !refused {
			continue
		}
		if bins[slot] == nil {
			bins[slot] = map[string]int{}
		}
		if status == "429" {
			bins[slot]["overload"]++
			continue
		}
		for name, count := range handlerDiagnostics(line) {
			if name != "retried_reviews" && name != "transaction_retries" {
				bins[slot][name] += count
			}
		}
	}
	if len(ends) != 0 {
		t.Fatal("unmatched log timestamps")
	}
}

func TestRefusalsFollowCompleteLogRecords(t *testing.T) {
	var log handlerLog
	start := time.Now()
	log.Write([]byte("started\nINFO review delivery status=5"))
	log.Write([]byte("03 elapsed_ms=12 cause=serialization retries=4\ninterrupted"))
	log.discardPartial()
	log.Write([]byte("INFO review delivery status=429 elapsed_ms=100 cause=none retries=0\nINFO review delivery status=503 elapsed_ms=2 cause=private retries=0\n"))
	log.ends[1] = start.Add(5*time.Second - 1)
	log.ends[2], log.ends[3] = start.Add(5*time.Second), start.Add(6*time.Second)
	bins := map[int]map[string]int{}
	log.windows(t, start, bins, nil)
	if len(bins) != 2 || len(bins[0]) != 1 || bins[0]["serialization"] != 1 || len(bins[5]) != 2 || bins[5]["overload"] != 1 || bins[5]["unclassified"] != 1 {
		t.Fatal(bins)
	}
}

// Parse complete handler log lines only after each gateway exits. Crashes
// can drop lines, so these samples never substitute for the receipt audit.
type handlerSample struct {
	Count int     `json:"count"`
	P99   float64 `json:"p99_ms"`
	Max   int64   `json:"max_ms"`
}

func handlerTimes(raw string) map[int]handlerSample {
	byCode := map[int][]time.Duration{}
	for line := range strings.Lines(raw) {
		if !strings.HasSuffix(line, "\n") {
			continue
		}
		_, fields, ok := strings.Cut(line, "review delivery status=")
		if !ok {
			continue
		}
		status, elapsed, ok := strings.Cut(strings.TrimSuffix(fields, "\n"), " elapsed_ms=")
		elapsed, _, _ = strings.Cut(elapsed, " ")
		code, errCode := strconv.Atoi(status)
		ms, errMS := strconv.ParseInt(elapsed, 10, 32)
		if !ok || errCode != nil || code < 100 || code > 599 || errMS != nil || ms < 0 {
			continue
		}
		byCode[code] = append(byCode[code], time.Duration(ms)*time.Millisecond)
	}
	result := map[int]handlerSample{}
	for code, values := range byCode {
		result[code] = handlerSample{len(values), percentile(values, .99), slices.Max(values).Milliseconds()}
	}
	return result
}

func lockTimeouts(raw string) map[string]int {
	counts := map[string]int{}
	for line := range strings.Lines(raw) {
		if !strings.HasSuffix(line, "\n") || !strings.Contains(line, "review delivery status=") || !strings.Contains(line, "_waits=") {
			continue
		}
		for _, field := range strings.Fields(line) {
			name, val, ok := strings.Cut(field, "=")
			switch name {
			case "ordered_waits", "concurrent_waits", "final_waits":
				if n, err := strconv.Atoi(val); ok && err == nil && n > 0 && n <= 8 {
					counts[name] += n
				}
			}
		}
	}
	return counts
}

func TestLockAttributionIncludesRecoveredTransactions(t *testing.T) {
	var raw bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&raw)
	logger := slog.Default()
	logDelivery(logger, decision{Status: 201, Locks: lockWaits{Ordered: 2}}, time.Second)
	logDelivery(logger, decision{Status: 503, Cause: "delivery_lock_timeout", Locks: lockWaits{Concurrent: 1}}, time.Second)
	raw.WriteString("INFO review delivery status=503 ordered_waits=3")
	if handlerTimes(raw.String())[503].Count != 1 || handlerDiagnostics(raw.String())["delivery_lock_timeout"] != 1 {
		t.Fatal("lost lock failure")
	}
	got := lockTimeouts(raw.String())
	if len(got) != 2 || got["ordered_waits"] != 2 || got["concurrent_waits"] != 1 {
		t.Fatal(got)
	}
}

func TestLockWindowsUseOnlyTheReportingDelivery(t *testing.T) {
	var log handlerLog
	start := time.Now()
	log.Write([]byte("INFO review delivery status=201 elapsed_ms=920 concurrent_waits=0 ordered_waits=1 final_waits=0 cause=none retries=0\n"))
	log.Write([]byte("INFO review delivery status=503 elapsed_ms=7200 concurrent_waits=0 ordered_waits=6 final_waits=2 cause=delivery_lock_timeout retries=4\n"))
	// Another member of the same group has the failure but no counters.
	log.Write([]byte("INFO review delivery status=503 elapsed_ms=7200 cause=delivery_lock_timeout retries=0\n"))
	log.Write([]byte("INFO review delivery status=503 elapsed_ms=1 ordered_waits=3"))
	log.ends[0] = start.Add(5*time.Second - 1)
	log.ends[1], log.ends[2] = start.Add(5*time.Second), start.Add(6*time.Second)
	windows := map[int]lockWindow{}
	log.windows(t, start, map[int]map[string]int{}, windows)
	if len(windows) != 2 || windows[0] != (lockWindow{Waits: 1, Receipts: 1}) ||
		windows[5] != (lockWindow{Waits: 8, Unavailable: 1}) {
		t.Fatal(windows)
	}
}

func handlerDiagnostics(raw string) map[string]int {
	result := map[string]int{}
	for line := range strings.Lines(raw) {
		if !strings.HasSuffix(line, "\n") {
			continue
		}
		_, fields, ok := strings.Cut(line, "review delivery status=")
		if !ok {
			continue
		}
		_, rest, ok := strings.Cut(strings.TrimSpace(fields), " cause=")
		cause, count, complete := strings.Cut(rest, " retries=")
		n, err := strconv.Atoi(count)
		if !ok || !complete || err != nil || n < 0 || n > 16 {
			continue
		}
		if strings.HasPrefix(fields, "503 ") {
			result[deliveryCause(decision{Status: 503, Cause: cause})]++
		}
		result["transaction_retries"] += n
		if n > 0 {
			result["retried_reviews"]++
		}
	}
	return result
}

func TestFailuresUseFixedInternalLabels(t *testing.T) {
	raw := "INFO review delivery status=503 elapsed_ms=43 cause=serialization retries=4\n" +
		"INFO review delivery status=503 elapsed_ms=13 cause=private-data retries=0\n" +
		"INFO review delivery status=201 elapsed_ms=31 cause=none retries=1\n" +
		"INFO review delivery status=503 elapsed_ms=4 cause=worker_timeout retries=0"
	got := handlerDiagnostics(raw)
	if len(got) != 4 || got["serialization"] != 1 || got["unclassified"] != 1 || got["retried_reviews"] != 2 || got["transaction_retries"] != 5 {
		t.Fatal(got)
	}
	if len(handlerTimes(raw)) != 2 || handlerTimes(raw)[503].Count != 2 {
		t.Fatal("missing complete handler log")
	}
}

func TestHandlerTimesExcludeInterruptedLogWrites(t *testing.T) {
	got := handlerTimes("INFO review delivery status=201 elapsed_ms=15\n" +
		"INFO review delivery status=429 elapsed_ms=0\n" +
		"INFO review delivery status=201 elapsed_ms=bad\n" +
		"INFO review delivery status=201 elapsed_ms=6\n" +
		"INFO review delivery status=201 elapsed_ms=100")
	if len(got) != 2 || got[201] != (handlerSample{2, 15, 15}) || got[429].Count != 1 {
		t.Fatal("incorrect handler timing", got)
	}
}

// The supervisor creates its own three disposable clusters. Its pipe accepts
// only named actions and never takes a path to an operator database.
type failoverLab struct {
	planned           bool
	drain             bool
	rejoin            bool
	fenceAfter        time.Time
	input             io.WriteCloser
	output            *json.Decoder
	other             *service
	confirmed         int
	prePromotion      int
	candidateReceipts map[string]bool
	blockedStarts     int
	partitionChecks   map[string]int
	walSync           string
	walCompression    string
	separateWAL       bool
	bufferMB          int
	primarySetupMS    int
	linkTimeouts      int
	waits             map[int]map[string]int
	storage           map[int]map[string]int
	events            []map[string]any
}

func prepareReplication(t *testing.T, s *site, partitions bool) *failoverLab {
	t.Helper()
	if os.Getenv("LAB_PG_BIN") == "" || os.Getenv("LOAD_PYTHON") == "" {
		t.Fatal("set LAB_PG_BIN and LOAD_PYTHON")
	}
	args := []string{"-I", "-B", "../tests/cluster.py"}
	if partitions {
		args = append(args, "--partitions")
	}
	cmd := exec.Command(s.g.backend.python, args...)
	input, err := cmd.StdinPipe()
	check(t, err)
	output, err := cmd.StdoutPipe()
	check(t, err)
	var diagnostic bytes.Buffer
	cmd.Stderr = &diagnostic
	check(t, cmd.Start())
	t.Cleanup(func() {
		_ = input.Close()
		if err := cmd.Wait(); err != nil {
			t.Error("disposable cluster failed", diagnostic.String())
		}
	})
	lab := &failoverLab{input: input, output: json.NewDecoder(output)}
	var cfg json.RawMessage
	check(t, lab.output.Decode(&cfg))
	check(t, os.Remove(filepath.Join(s.state, "index.db")))
	put(t, filepath.Join(s.state, "postgres.json"), cfg)
	check(t, exec.CommandContext(t.Context(), s.g.backend.python, "-I", "-B", "-m", "inventory_core.receiver", "init", s.state).Run())
	return lab
}

func (l *failoverLab) change(t *testing.T, command string) (json.RawMessage, int, []string) {
	t.Helper()
	_, err := fmt.Fprintln(l.input, command)
	check(t, err)
	var message struct {
		Config          json.RawMessage
		Rows            int
		Receipts        []string
		Waits           map[int]map[string]int
		Storage         map[int]map[string]int
		Blocked         int            `json:"blocked_starts"`
		PartitionChecks map[string]int `json:"partition_checks"`
		PrimarySetupMS  int            `json:"primary_setup_ms"`
		LinkTimeouts    int            `json:"link_timeouts"`
		BufferMB        int            `json:"buffer_mb"`
		WALSync         string         `json:"wal_sync_method"`
		WALCompression  string         `json:"wal_compression"`
		SeparateWAL     bool           `json:"separate_wal"`
	}
	check(t, l.output.Decode(&message))
	l.blockedStarts = message.Blocked
	l.partitionChecks = message.PartitionChecks
	l.bufferMB = message.BufferMB
	l.walSync = message.WALSync
	l.walCompression = message.WALCompression
	l.separateWAL = message.SeparateWAL
	l.primarySetupMS = message.PrimarySetupMS
	l.linkTimeouts = message.LinkTimeouts
	l.waits = message.Waits
	l.storage = message.Storage
	return message.Config, message.Rows, message.Receipts
}

func (l *failoverLab) checkReplica(t *testing.T, count int, report map[string]any) {
	t.Helper()
	_, replicated, _ := l.change(t, "compare")
	if replicated != count {
		t.Fatal("replicated count mismatch")
	}
	report["replica_rows"] = replicated
	if l.separateWAL != (os.Getenv("LAB_WAL_ROOT") != "") {
		t.Fatal("WAL placement disagrees with configuration")
	}
	report["separate_wal"] = l.separateWAL
	if os.Getenv("LOAD_TIMINGS") == "1" {
		if len(l.waits) == 0 {
			t.Fatal("missing writer wait samples")
		}
		report["writer_5s"] = l.waits
		if len(l.storage) == 0 || l.walSync == "" || l.bufferMB <= 0 {
			t.Fatal("missing storage samples")
		}
		report["storage_5s"] = l.storage
		report["buffer_mb"] = l.bufferMB
		report["wal_sync_method"] = l.walSync
		mode := os.Getenv("LAB_WAL_COMPRESSION")
		if mode == "" {
			mode = "off"
		}
		if l.walCompression != mode {
			t.Fatal("WAL compression disagrees with configuration")
		}
		report["wal_compression"] = l.walCompression
		if l.primarySetupMS <= 0 || l.primarySetupMS > 35000 || l.linkTimeouts < 0 {
			t.Fatal("invalid primary setup measurements")
		}
		report["primary_setup_ms"] = l.primarySetupMS
		report["link_timeouts"] = l.linkTimeouts
	}
}

func (l *failoverLab) startPeer(t *testing.T, d *service) {
	t.Helper()
	s := d.site
	root := t.TempDir()
	check(t, os.Chmod(root, 0700))
	// The gateways have separate keys and local copies of the same approved
	// material. Neither receives the source file used by the driver.
	for _, name := range []string{"partners", "registers", "claims.key", "postgres.json"} {
		base := filepath.Join(s.state, name)
		check(t, filepath.WalkDir(base, func(p string, item fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(s.state, p)
			if err != nil {
				return err
			}
			dest := filepath.Join(root, rel)
			if item.IsDir() {
				return os.Mkdir(dest, 0700)
			}
			raw, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			return os.WriteFile(dest, raw, 0600)
		}))
	}
	identity := filepath.Join(t.TempDir(), "peer")
	s.servers.issue(t, identity, true, s.clients)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	l.other = &service{binary: d.binary, addr: ln.Addr().String(), site: &site{state: root, serverDir: identity, g: &gateway{backend: worker{python: s.g.backend.python, state: root}}}}
	check(t, ln.Close())
	t.Cleanup(func() { l.other.stop(t, true) })
	l.other.start(t)
}

func (l *failoverLab) verifyCandidate(t *testing.T, senders []*loadSender) {
	_, _, receipts := l.change(t, "fence")
	candidate := make(map[string]bool, len(receipts))
	for _, v := range receipts {
		if !receiptPattern.MatchString(v) || candidate[v] {
			t.Fatal("invalid or duplicate candidate receipt")
		}
		candidate[v] = true
	}
	l.candidateReceipts = candidate
	for _, s := range senders {
		check(t, s.box.groupTx(false, func(j journal) error {
			return j.confirmed.ForEach(func(key, value []byte) error {
				e, err := s.box.decode(s.box.done, string(key), value)
				if err != nil {
					return err
				}
				if !candidate[e.Receipt] {
					return errors.New("confirmed receipt absent from promotion candidate")
				}
				l.confirmed++
				return nil
			})
		}))
	}
	if l.confirmed == 0 {
		t.Fatal("no pre-failure receipts verified")
	}
	l.prePromotion = len(receipts)
}

func plannedHandoff(profile, value string) (bool, error) {
	if value == "" || value == "0" {
		return false, nil
	}
	if value != "1" || profile != "checkpoint-cutover" {
		return false, errors.New("LAB_WAL_HANDOFF=1 requires checkpoint-cutover")
	}
	return true, nil
}

func rejoinMode(profile string, planned bool, raw string) (bool, error) {
	if raw == "" || raw == "0" {
		return false, nil
	}
	if raw != "1" || planned || profile != "checkpoint-cutover" {
		return false, errors.New("LAB_WAL_REJOIN=1 requires an unplanned checkpoint-cutover")
	}
	return true, nil
}

func drainHandoff(planned bool, raw string) (bool, error) {
	if raw == "" || raw == "0" {
		return false, nil
	}
	if raw != "1" || !planned {
		return false, errors.New("LAB_DRAIN_HANDOFF=1 requires LAB_WAL_HANDOFF=1")
	}
	return true, nil
}

func TestSenderDrainRequiresPlannedHandoff(t *testing.T) {
	for _, planned := range []bool{false, true} {
		for _, raw := range []string{"", "0", "1", "true"} {
			want := planned && raw == "1"
			invalid := (raw == "1" && !planned) || raw == "true"
			if got, err := drainHandoff(planned, raw); got != want || (err != nil) != invalid {
				t.Fatal(planned, raw, got, err)
			}
		}
	}
}

func (l *failoverLab) intervene(t *testing.T, d *service, senders []*loadSender, action string, start time.Time) {
	t.Helper()
	if l.drain && action == "isolate" {
		l.intervene(t, d, senders, "drain", start)
	}
	if (l.drain || l.rejoin) && action == "fence" {
		if l.fenceAfter.IsZero() {
			t.Fatal("missing writer disconnection")
		}
		check(t, waitUntil(t.Context(), l.fenceAfter))
		if l.rejoin {
			l.intervene(t, d, senders, "rejoin", start)
		}
	}
	begin := time.Since(start)
	if action == "isolate" && l.planned {
		action = "handoff"
	}
	switch action {
	case "drain":
		drainWatches(t, senders)
	case "first_down":
		d.stop(t, true)
	case "first_up":
		d.start(t)
	case "second_down":
		l.other.stop(t, true)
	case "second_up":
		l.other.start(t)
	case "pause", "resume", "wal_cut", "ack_cut", "heal", "isolate", "handoff", "rejoin":
		l.change(t, action)
		if (l.drain && action == "handoff") || (l.rejoin && action == "isolate") {
			// Always leave the writer isolated for the full outage.
			l.fenceAfter = time.Now().Add(6 * time.Second)
		}
	case "fence":
		l.verifyCandidate(t, senders)
		t.Logf("candidate holds all %d saved receipts among %d deliveries", l.confirmed, l.prePromotion)
	case "promote":
		cfg, _, _ := l.change(t, action)
		for _, g := range []*service{d, l.other} {
			g.stop(t, true)
			check(t, publish(g.site.state, "postgres.json", cfg))
			g.start(t)
		}
		if l.drain {
			for _, s := range senders {
				s.start(t, d)
			}
		}
	case "senders_down":
		for _, s := range senders {
			s.stop(t, true)
		}
	case "senders_up":
		for _, s := range senders {
			s.start(t, d)
		}
	case "rotate":
		d.fault(t, stage{"rotate", 1, 1}, 3)
	case "check":
		d.fault(t, stage{"rotate", 1, 1}, 5)
	default:
		t.Fatal("unexpected intervention")
	}
	l.events = append(l.events, map[string]any{"action": action, "start_ms": begin.Milliseconds(), "end_ms": time.Since(start).Milliseconds()})
	t.Logf("%s at %.2fs", action, begin.Seconds())
}

func TestReplicatedSchedules(t *testing.T) {
	t.Setenv("OUTBOX_RATE", "160")
	for name, seconds := range map[string]int{"startup": 15, "paired": 120, "handoff": 60, "endurance": 300, "partition": 300, "cutover": 300, "outage": 45, "outage-cutover": 45} {
		stages := schedule(name)
		if len(stages) != 1 || stages[0].seconds != seconds {
			t.Fatal("wrong duration", name)
		}
		events := interventions(name)
		needsRelay := false
		for _, action := range events {
			if action == "isolate" || action == "wal_cut" || action == "ack_cut" {
				needsRelay = true
			}
		}
		if partitioned(name) != needsRelay {
			t.Fatal("cluster topology disagrees with interventions", name)
		}
		if (name == "paired" || name == "startup") && len(events) != 0 {
			t.Fatal("control must have no faults")
		}
		if shortOutage(name) {
			if !partitioned(name) || events[10] != "isolate" || events[16] != "fence" ||
				(name == "outage" && (afterFence(name) || events[22] != "promote")) ||
				(name == "outage-cutover" && (!afterFence(name) || len(events) != 2)) {
				t.Fatal("short profiles must differ only after verified fencing", name)
			}
		}
		if name == "partition" {
			for at, action := range map[int]string{50: "wal_cut", 57: "heal", 67: "ack_cut", 72: "heal", 104: "isolate", 110: "fence", 116: "promote"} {
				if events[at] != action {
					t.Fatalf("missing %s at %d", action, at)
				}
			}
		}
		if name == "cutover" && (events[110] != "fence" || events[116] != "") {
			t.Fatal("cutover must follow the fence without a scheduled delay")
		}
		if name != "paired" && name != "startup" && events[110] != "fence" && events[24] != "fence" && events[16] != "fence" {
			t.Fatal("missing fencing check", name)
		}
	}
}

func partitioned(profile string) bool {
	return profile == "partition" || profile == "cutover" || shortOutage(profile)
}

func shortOutage(profile string) bool {
	return profile == "outage" || profile == "outage-cutover"
}

func afterFence(profile string) bool {
	return profile == "cutover" || profile == "outage-cutover"
}

func interventions(profile string) map[int]string {
	if shortOutage(profile) {
		events := map[int]string{10: "isolate", 16: "fence"}
		if !afterFence(profile) {
			events[22] = "promote"
		}
		return events
	}
	if profile == "handoff" {
		return map[int]string{5: "first_down", 10: "first_up", 14: "pause", 19: "resume", 24: "fence", 27: "promote", 38: "senders_down", 41: "senders_up", 46: "second_down", 51: "second_up"}
	}
	if profile != "endurance" && !partitioned(profile) {
		return nil
	}
	events := map[int]string{
		20: "first_down", 30: "first_up",
		50: "pause", 57: "resume",
		80: "senders_down", 88: "senders_up",
		110: "fence", 116: "promote",
		150: "second_down", 158: "second_up",
		180: "pause", 186: "resume",
		210: "first_down", 211: "second_down", 216: "first_up", 220: "second_up",
		245: "rotate", 248: "check",
	}
	if partitioned(profile) {
		events[50], events[57] = "wal_cut", "heal"
		events[67], events[72] = "ack_cut", "heal"
		events[104] = "isolate"
		if profile == "cutover" {
			delete(events, 116)
		}
	}
	return events
}

// Keep dispatch independent of fault injection, waiting for processes and
// sampling the queue. Lag includes time blocked on a full producer channel.
func arrivals(ctx context.Context, input *bufio.Reader, start time.Time, rate int, dispatch []time.Duration, jobs []chan submission) error {
	for i := range dispatch {
		raw, err := input.ReadBytes('\n')
		if err != nil {
			return err
		}
		due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		if err := waitUntil(ctx, due); err != nil {
			return err
		}
		select {
		case jobs[i%len(jobs)] <- submission{i, bytes.TrimSuffix(raw, []byte{'\n'}), due}:
			dispatch[i] = time.Since(due)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for _, ch := range jobs {
		close(ch)
	}
	return nil
}

// Reconstruct the one-second boundary samples by review index.
// Count from local acceptance until the final validated network reply. This
// cannot measure time spent persisting an already observed reply.
func awaitingReceipts(p stage, durable, receipts []time.Duration) []int {
	changes := make([]int, p.seconds+1)
	for i, lag := range durable {
		due := time.Duration(i) * time.Second / time.Duration(p.rate)
		start := int((due + lag + time.Second - 1) / time.Second)
		stop := int((due + receipts[i] + time.Second - 1) / time.Second)
		if start >= stop || start > p.seconds {
			continue
		}
		changes[start]++
		if stop <= p.seconds {
			changes[stop]--
		}
	}
	for i := 1; i < len(changes); i++ {
		changes[i] += changes[i-1]
	}
	return changes
}

func TestAwaitingReceipts(t *testing.T) {
	got := awaitingReceipts(stage{"example", 3, 2},
		[]time.Duration{time.Second, 500 * time.Millisecond, 0, time.Second},
		[]time.Duration{3 * time.Second, time.Second, 0, 3 * time.Second})
	if !slices.Equal(got, []int{0, 2, 1, 1}) {
		t.Fatal("incorrect in-flight samples", got)
	}
}

func TestCutoverRequiresAnExplicitHandoff(t *testing.T) {
	for raw, want := range map[string]bool{"": false, "0": false, "1": true} {
		planned, err := plannedHandoff("checkpoint-cutover", raw)
		if err != nil || planned != want {
			t.Fatal(raw, planned, err)
		}
	}
	for _, mode := range []string{"checkpoint", "partition", "cutover", "smoke"} {
		if _, err := plannedHandoff(mode, "1"); err == nil {
			t.Fatal("handoff mislabeled", mode)
		}
	}
	if _, err := plannedHandoff("checkpoint-cutover", "yes"); err == nil {
		t.Fatal("invalid handoff flag")
	}
}

func TestRejoinOnlyAfterAnAbruptPartition(t *testing.T) {
	for _, tc := range []struct {
		profile, flag             string
		planned, enabled, invalid bool
	}{
		{"checkpoint-cutover", "1", false, true, false},
		{"checkpoint-cutover", "0", true, false, false},
		{"checkpoint-cutover", "", false, false, false},
		{"checkpoint-cutover", "1", true, false, true},
		{"checkpoint-cutover", "auto", false, false, true},
		{"cutover", "1", false, false, true},
		{"checkpoint", "1", false, false, true},
	} {
		got, err := rejoinMode(tc.profile, tc.planned, tc.flag)
		if got != tc.enabled || (err != nil) != tc.invalid {
			t.Fatal(tc, got, err)
		}
	}
}
