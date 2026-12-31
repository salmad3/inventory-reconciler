package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"os/exec"
	"strings"
	"sync"
	"time"
)

const workerLifetime = 256
const workerBudget = 9 * time.Second

type worker struct {
	volumes                storageChecks
	python, state          string
	groups, persistJournal bool
}

func (w worker) command(ctx context.Context, action string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, w.python, "-I", "-B", "-m", "inventory_core.receiver", action, w.state)
	if w.groups {
		cmd.Args = append(cmd.Args, "--groups")
	}
	if w.persistJournal {
		cmd.Args = append(cmd.Args, "--persist-journal")
	}
	cmd.Env = []string{"LC_ALL=C"}
	cmd.Dir = w.state
	return cmd
}

func (w worker) ready(ctx context.Context) bool {
	return w.readiness(ctx) == ""
}

func preflightCause(raw []byte) string {
	cause := strings.TrimSuffix(string(raw), "\n")
	if cause == "database_connect_timeout" {
		return cause
	}
	return knownCause(cause)
}

func (w worker) readiness(ctx context.Context) string {
	if !w.volumes.current() {
		return "storage_placement"
	}
	check, stop := context.WithTimeout(ctx, workerBudget)
	defer stop()
	raw, err := w.command(check, "check").Output()
	if check.Err() != nil {
		return "worker_timeout"
	}
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			return preflightCause(exit.Stderr)
		}
		return "worker_start"
	}
	var r struct {
		Status, Protocol int
		GroupSize        int  `json:"group_size"`
		PersistJournal   bool `json:"persist_journal"`
	}
	if json.Unmarshal(raw, &r) != nil || r.Status != 200 || r.Protocol != 2 ||
		r.PersistJournal != w.persistJournal || (w.groups && r.GroupSize != maxWorkers) {
		return "worker_protocol"
	}
	return ""
}

// The same read-only check used at startup verifies the index and both
// members of a configured pair. No delivery ID or body goes to this process.
func (w worker) probe(ctx context.Context) bool {
	start := time.Now()
	ok := w.ready(ctx)
	slog.Info("storage probe", "ready", ok, "elapsed_ms", time.Since(start).Milliseconds())
	return ok
}

// Admission bounds all in-flight leases. Each lease owns both ends of the
// request/reply exchange until a complete, correctly numbered answer arrives.
type workerPool struct {
	mu         sync.Mutex
	idle       []*process
	writer     chan struct{}
	closed     bool
	busy       bool
	waiting    []*delivery
	groupWait  time.Duration
	groupLimit int
	wakeup     chan struct{}
}

type process struct {
	cmd      *exec.Cmd
	input    io.WriteCloser
	output   *bufio.Reader
	sequence int
}

func (p *process) stop() {
	_ = p.input.Close()
	_ = p.cmd.Process.Kill()
	_ = p.cmd.Wait()
}

func (pool *workerPool) close() {
	pool.mu.Lock()
	pool.closed = true
	rest := pool.idle
	pool.idle = nil
	pool.mu.Unlock()
	for _, p := range rest {
		p.stop()
	}
}

func (pool *workerPool) take(w worker, needed int) *process {
	pool.mu.Lock()
	if pool.closed {
		pool.mu.Unlock()
		return nil
	}
	if n := len(pool.idle); n > 0 {
		p := pool.idle[n-1]
		pool.idle = pool.idle[:n-1]
		pool.mu.Unlock()
		if p.sequence+needed <= workerLifetime {
			return p
		}
		p.stop()
		return w.startProcess(false)
	}
	pool.mu.Unlock()
	return w.startProcess(false)
}

// A session lives beyond one request. Its owner kills it on cancellation.
func (w worker) startProcess(announce bool) *process {
	cmd := w.command(context.Background(), "coordinated")
	if announce {
		cmd.Args = append(cmd.Args, "--announce")
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return nil
	}
	if err := cmd.Start(); err != nil {
		in.Close()
		out.Close()
		return nil
	}
	return &process{cmd: cmd, input: in, output: bufio.NewReaderSize(out, 512)}
}

// Called only at startup, before admission opens. Require a store check on
// each private pipe, and never put a partially initialized set in the pool.
func (pool *workerPool) warm(ctx context.Context, w worker, count int) bool {
	if count < 0 || count > maxWorkers || ctx.Err() != nil {
		return false
	}
	if count == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, 9*time.Second)
	defer cancel()
	var started []*process
	defer func() {
		for _, p := range started {
			p.stop()
		}
	}()
	for range count {
		p := w.startProcess(true)
		if p == nil {
			return false
		}
		started = append(started, p)
	}
	expected := "ready 2\n"
	if w.groups {
		expected = "groups 2\n"
	}
	for _, p := range started {
		stop := context.AfterFunc(ctx, func() { _ = p.cmd.Process.Kill() })
		line, err := p.output.ReadSlice('\n')
		if !stop() || err != nil || string(line) != expected {
			return false
		}
	}
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if pool.closed || len(pool.idle) > 0 || ctx.Err() != nil {
		return false
	}
	pool.idle = started
	started = nil
	return true
}

func (pool *workerPool) release(p *process, healthy bool) {
	pool.mu.Lock()
	keep := healthy && !pool.closed && p.sequence < workerLifetime && len(pool.idle) < maxWorkers
	if keep {
		pool.idle = append(pool.idle, p)
	}
	pool.mu.Unlock()
	if !keep {
		p.stop()
	}
}

// Only a prepared review needs the writer. A caller waiting here has
// released its SQLite snapshot. Replays can proceed without a permit.
func (pool *workerPool) writePermit() chan struct{} {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if pool.writer == nil {
		pool.writer = make(chan struct{}, 1)
	}
	return pool.writer
}

func (p *process) exchange(ctx context.Context, pool *workerPool, grouped bool, batch []*delivery) ([]decision, bool) {
	if grouped {
		if _, err := p.input.Write([]byte{byte(len(batch))}); err != nil {
			return nil, false
		}
	}
	for _, r := range batch {
		header := r.pin + " " + r.id + "\n"
		frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(r.body)))
		frame = append(frame, header...)
		if _, err := p.input.Write(frame); err != nil {
			return nil, false
		}
		if _, err := p.input.Write(r.body); err != nil {
			return nil, false
		}
	}
	line, err := p.output.ReadSlice('\n')
	if err != nil {
		return nil, false
	}
	granted := string(line) == "write\n"
	if granted {
		permit := pool.writePermit()
		select {
		case permit <- struct{}{}:
			defer func() { <-permit }()
		case <-ctx.Done():
			return nil, false
		}
		if ctx.Err() != nil {
			return nil, false
		}
		if _, err = p.input.Write([]byte{'+'}); err != nil {
			return nil, false
		}
		line, err = p.output.ReadSlice('\n')
		if err != nil {
			return nil, false
		}
	}
	results := make([]decision, len(batch))
	for i := range results {
		if i > 0 {
			line, err = p.output.ReadSlice('\n')
			if err != nil {
				return nil, false
			}
		}
		result, ok := p.readDecision(line)
		if !ok || !result.validPhase(grouped, granted) {
			return nil, false
		}
		results[i] = result
	}
	return results, true
}

// Never accept a pre-write failure label after the writer permit crossed
// the pipe. A broken exchange has an uncertain outcome and cannot be retried here.
func (r decision) validPhase(grouped, granted bool) bool {
	switch r.Cause {
	case "standby_lookup", "connection_lookup":
		return grouped && !granted && r.Status == 503
	case "connection_prewrite", "connection_write", "connection_commit":
		// Ungrouped PostgreSQL sessions acquire their own database locks.
		return (!grouped || granted) && r.Status == 503
	case "connection_verify":
		// Replayed receipts need verification without a new writer permit.
		return r.Status == 503
	}
	return true
}

func (p *process) readDecision(line []byte) (decision, bool) {
	p.sequence++
	var r struct {
		decision
		Sequence int `json:"sequence"`
	}
	if json.Unmarshal(line, &r) != nil || r.Sequence != p.sequence || r.Retries < 0 || r.Retries > 16 || !r.Locks.valid() {
		return decision{}, false
	}
	switch r.Status {
	case 200, 201:
		return r.decision, receiptPattern.MatchString(r.Receipt)
	case 403, 409, 422, 503:
		return r.decision, r.Receipt == ""
	}
	return decision{}, false
}

func interrupted(ctx context.Context) decision {
	cause := "worker_cancelled"
	if ctx.Err() == context.DeadlineExceeded {
		cause = "worker_timeout"
	}
	return decision{Status: 503, Cause: cause}
}

func (pool *workerPool) dispatch(parent context.Context, w worker, pin, id string, data []byte, p permit) decision {
	ctx, cancel := context.WithTimeout(parent, workerBudget)
	defer cancel()
	if ctx.Err() != nil {
		return interrupted(ctx)
	}
	if len(data) > maxBody {
		return decision{Status: 413}
	}
	r := &delivery{ctx: ctx, permit: p, pin: pin, id: id, body: data}
	if w.groups {
		return pool.enqueue(w, r)
	}
	return pool.execute(ctx, w, []*delivery{r})[0]
}

func (pool *workerPool) execute(ctx context.Context, w worker, batch []*delivery) []decision {
	failed := func(result decision) []decision {
		all := make([]decision, len(batch))
		for i := range all {
			all[i] = result
		}
		return all
	}
	if ctx.Err() != nil {
		return failed(interrupted(ctx))
	}
	if !w.volumes.current() {
		return failed(decision{Status: 503, Cause: "storage_placement"})
	}
	p := pool.take(w, len(batch))
	if p == nil {
		return failed(decision{Status: 503, Cause: "worker_start"})
	}
	// A timed-out session cannot be reused. Its next output might belong
	// to the abandoned request, even when the transaction already committed.
	stop := context.AfterFunc(ctx, func() { _ = p.cmd.Process.Kill() })
	res, valid := p.exchange(ctx, pool, w.groups, batch)
	valid = stop() && ctx.Err() == nil && valid
	pool.release(p, valid)
	if !valid {
		if ctx.Err() != nil {
			return failed(interrupted(ctx))
		}
		return failed(decision{Status: 503, Cause: "worker_protocol"})
	}
	if w.groups {
		logGroup(slog.Default(), res)
	}
	return res
}
