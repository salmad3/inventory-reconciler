package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptrace"
	"os"
	"sync/atomic"
	"syscall"
	"time"
)

type progress struct {
	refilled bool
	Sent     int   `json:"confirmed_this_pass"`
	Pending  int   `json:"pending"`
	Held     int   `json:"held"`
	Oldest   int64 `json:"oldest_pending_unix_ms,omitempty"`
}

func (p *progress) pending(e entry) {
	p.Pending++
	if p.Oldest == 0 || e.Created < p.Oldest {
		p.Oldest = e.Created
	}
}

func binding(base string, c *tls.Config) string {
	return routeFor(base, fingerprint(c.Certificates[0].Certificate[0]))
}

func routeFor(base, pin string) string {
	return fingerprint([]byte("v1\x00" + base + "\x00" + pin))
}

func waitUntil(ctx context.Context, next time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if delay := time.Until(next); delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return nil
}

type phaseSample struct {
	Phase   string `json:"phase"`
	End     int64  `json:"ended_unix_us"`
	Elapsed int64  `json:"elapsed_us"`
}

type senderSample struct {
	phaseSample
	Outcome  string `json:"outcome,omitempty"`
	After503 string `json:"after_503,omitempty"`
}

func postOutcome(r attempt) string {
	switch {
	case r.err == nil:
		return "confirmed"
	case r.code == 503:
		return "unavailable"
	case r.code == 429:
		return "overload"
	case r.retry && r.code == 0:
		return "unconfirmed"
	default:
		return "other"
	}
}

// These optional samples contain only durations, timestamps and fixed labels. Losing
// a diagnostic write must never change the result of a committed delivery.
func (d *consumer) observe(phase string, began time.Time) {
	d.record(phase, began, "", "")
}

// Classify the next attempt against the same durable entry. A different
// request on this route cannot resolve an earlier 503. Log no identifiers.
func (d *consumer) recordPost(began time.Time, before entry, r attempt) {
	if d.timings == nil {
		return
	}
	outcome := postOutcome(r)
	var after string
	if before.Code == 503 {
		after = outcome
		if r.err == nil {
			if r.code == 200 {
				after = "replayed"
			} else {
				after = "created"
			}
		}
	}
	d.record("post", began, outcome, after)
}

func (d *consumer) record(phase string, began time.Time, outcome, after string) {
	if d.timings == nil {
		return
	}
	now := time.Now()
	_ = d.timings.Encode(senderSample{phaseSample{phase, now.UnixMicro(), now.Sub(began).Microseconds()}, outcome, after})
}

const defaultFlushAfter = 250 * time.Millisecond

func validFlushAfter(t time.Duration) bool {
	return t >= time.Millisecond && t <= time.Second
}

type consumer struct {
	emitCheckpoints bool
	checkpoints     *json.Encoder
	flushAfter      time.Duration
	finishCurrent   bool
	timings         *json.Encoder
	box             *outbox
	transport       http.RoundTripper
	target          string
	interval        time.Duration
	pace            senderPace
	next            time.Time
	lastCode        int
	failures        int
}

// Retry-After is a lower bound. During a shared outage, rotating to another
// ID or gateway must not reset the pause. Jitter separates independent queues.
func (d *consumer) routeDelay(r attempt) time.Duration {
	if !r.retry || r.err == nil {
		d.failures = 0
		return 0
	}
	if r.code != d.lastCode {
		d.failures = 0
		d.lastCode = r.code
	}
	d.failures = min(d.failures+1, 3)
	pause := max(r.wait, 200*time.Millisecond)
	if d.failures == 1 {
		return pause
	}
	// Preserve fast route rotation after one disconnect. When the same
	// failure repeats, pace the whole queue and spread out the next wave.
	switch r.code {
	case 0:
		pause = max(pause, retryDelay(d.failures-1, 0))
	case 429, 502, 503, 504:
		floor := time.Second + time.Duration(d.failures-2)*500*time.Millisecond
		pause = max(pause, floor+rand.N(500*time.Millisecond))
	}
	return pause
}

// A watch can revisit a small number of refused IDs after a validated
// reply. Keep only keys, never bodies. Read the saved attempt and deadline
// again before retrying. One-shot drains never revisit an ID.
type refusedKey struct {
	id            string
	created, next int64
}

type refusedBatch []refusedKey

func (r *refusedBatch) remember(e entry) {
	*r = append(*r, refusedKey{e.ID, e.Created, e.Next})
}

func (r refusedBatch) due(now int64) bool {
	for _, k := range r {
		if k.next <= now {
			return true
		}
	}
	return false
}

// One healthy reply can release several keys with different deadlines.
// Keep later keys eligible for the rest of this scan. A fresh read still
// decides whether each individual send is allowed.
func (r *refusedBatch) takeDue(now int64) []string {
	var ids []string
	later := (*r)[:0]
	for _, k := range *r {
		if k.next <= now {
			ids = append(ids, k.id)
		} else {
			later = append(later, k)
		}
	}
	*r = later
	return ids
}

const handshakeBackoff = 4 // 3.2 to 6.4 seconds per ID. Route pacing still applies.

// A full listener can close a new connection during TLS. In an adaptive
// watch, limit the next delay only on positive evidence of that close.
// A different connection can win a parallel dial. Any acquired connection
// keeps the normal backoff for a potentially lost reply.
func (d *consumer) send(ctx context.Context, e entry, watch bool) attempt {
	if !watch || d.pace.start == 0 || e.Attempts <= handshakeBackoff {
		return post(ctx, d.transport, d.target, e.ID, e.Body)
	}
	var closed, connected atomic.Bool
	trace := &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
				errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
				closed.Store(true)
			}
		},
	}
	r := post(httptrace.WithClientTrace(ctx, trace), d.transport, d.target, e.ID, e.Body)
	r.handshakeClosed = r.retry && r.code == 0 && ctx.Err() == nil && closed.Load() && !connected.Load()
	return r
}

// Publish only after the transaction and placement checks have succeeded.
// A restart takes a fresh, synced snapshot even if the last reply was lost.
// Each continuation releases the journal lock before writing to the pipe.
func (d *consumer) publish(ctx context.Context, page checkpointPageResult) error {
	for {
		if page.Source == "" {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			page, err = d.box.advanceCheckpoint()
			if err != nil {
				return err
			}
		}
		if err := d.checkpoints.Encode(page); err != nil {
			return err
		}
		if !page.More {
			return nil
		}
		page = checkpointPageResult{}
	}
}

func (d *consumer) pass(ctx context.Context, watch bool) (progress, error) {
	var p progress
	// Snapshot the names before successful sends remove directory entries.
	began := time.Now()
	view, err := d.box.snapshot(d.transport != nil)
	d.observe("scan", began)
	if err != nil {
		return p, errBox
	}
	// A threshold is checked before starting another request. Never delay
	// the end of a batch waiting for work, or hold failures for coalescing.
	threshold := d.flushAfter
	if threshold == 0 {
		threshold = defaultFlushAfter
	}
	var results []outcome
	var savedRetry int64
	flush := func() error {
		if len(results) == 0 {
			return nil
		}
		batch := results
		results = nil
		began := time.Now()
		if !d.box.grouped {
			defer d.observe("persist", began)
			return d.box.finish(batch[0].before, batch[0].result)
		}
		commit, err := d.box.commitOutcomes(batch)
		d.observe("persist", began)
		if err != nil {
			return err
		}
		p.refilled = watch && commit.more
		savedRetry = commit.retryAt
		page := commit.page
		if d.checkpoints != nil && page.Confirmed > page.After {
			return d.publish(ctx, page)
		}
		return nil
	}
	var refused refusedBatch
	var recovery pendingView
	healthy := false
	for len(view.ids) > 0 || len(recovery.ids) > 0 {
		retrying := len(recovery.ids) > 0
		current := &view
		if retrying {
			current = &recovery
		}
		snapshot := current.ids
		began = time.Now()
		rows, err := current.next(d.box)
		d.observe("read", began)
		if err != nil {
			return p, errBox
		}
		var started time.Time
		for index, e := range rows {
			if err := ctx.Err(); err != nil {
				if saveErr := flush(); saveErr != nil {
					return p, saveErr
				}
				return p, err
			}
			switch e.State {
			case "confirmed":
				continue
			case "held":
				p.Held++
				continue
			}
			canRevisit := watch && d.box.grouped && !retrying && len(refused) < groupSize*2
			if d.transport == nil || time.Now().UnixMilli() < e.Next {
				// A restart can land just before a saved retry becomes due.
				// Keep sending eligible lines while the deadline runs down.
				if d.transport != nil && d.box.receiptCheckpoint && canRevisit {
					refused.remember(e)
				} else {
					p.pending(e)
				}
				continue
			}
			// An overdue pacing deadline cannot offset time already spent
			// waiting for replies. Release those slots before another POST.
			if len(results) > 0 && time.Since(started)+max(0, time.Until(d.next)) >= threshold {
				if err := flush(); err != nil {
					return p, err
				}
			}
			began = time.Now()
			if err := waitUntil(ctx, d.next); err != nil {
				if saveErr := flush(); saveErr != nil {
					return p, saveErr
				}
				return p, err
			}
			if !d.box.storageCurrent() {
				return p, errQueuePlacement
			}
			d.observe("pace", began)
			began = time.Now()
			parent := ctx
			end := began.Add(attemptBudget)
			if watch && d.finishCurrent {
				// A planned stop can wait for one reply. Preserve a tighter
				// outer deadline and never detach the scan or a retry.
				if deadline, ok := ctx.Deadline(); ok && deadline.Before(end) {
					end = deadline
				}
				parent = context.WithoutCancel(ctx)
			}
			if err := ctx.Err(); err != nil {
				if saveErr := flush(); saveErr != nil {
					return p, saveErr
				}
				return p, err
			}
			d.next = began.Add(d.interval)
			attemptCtx, cancel := context.WithDeadline(parent, end)
			r := d.send(attemptCtx, e, watch)
			replied := time.Now()
			cancel()
			d.recordPost(began, e, r)
			if d.pace.start != 0 {
				queued := index+1 < len(rows) || len(current.ids) > 0
				d.pace.observe(replied, r, queued)
				d.interval = d.pace.interval()
				d.next = began.Add(d.interval)
			}
			if len(results) == 0 {
				started = time.Now()
			}
			results = append(results, outcome{e, r})
			if r.err != nil {
				if err := flush(); err != nil {
					return p, err
				}
			}
			pause := d.routeDelay(r)
			healthy = r.err == nil
			switch {
			case r.err == nil:
				p.Sent++
			case r.retry:
				if canRevisit {
					e.Next = savedRetry
					refused.remember(e)
				} else {
					p.pending(e)
				}
				// A journal sync can consume some or all of the route pause.
				// The failed ID still has its own durable deadline.
				if resume := replied.Add(pause); resume.After(d.next) {
					d.next = resume
				}
			default:
				p.Held++
			}
			// One missing receipt can stall an entire source. Revisit it
			// after a verified reply, subject to its saved retry deadline.
			// A watch without checkpoints still waits for multiple refusals.
			revisit := len(refused) > 1 || (d.box.receiptCheckpoint && len(refused) == 1)
			if !retrying && healthy && revisit && index+1 < len(rows) && refused.due(time.Now().UnixMilli()) {
				current.ids = snapshot[index+1:]
				current.prefix = append(rows[index+1:], current.prefix...)
				break
			}
		}
		if err := flush(); err != nil {
			return p, err
		}
		if healthy && len(recovery.ids) == 0 && len(refused) > 0 {
			recovery = pendingView{ids: refused.takeDue(time.Now().UnixMilli())}
		}
	}
	for _, k := range refused {
		p.pending(entry{Created: k.created})
	}
	return p, nil
}

// An empty scan just after a successful burst is common. Keep polling at
// the active interval for one second before returning to the idle cadence.
// A concurrent producer can refill even a short batch before the final
// receipt commits. Only rescan immediately after progress without refusals.
type scanClock struct {
	activeUntil time.Time
}

func (clock *scanClock) delay(now time.Time, grouped bool, p progress) time.Duration {
	if !grouped || p.Held > 0 || p.Pending > 0 {
		clock.activeUntil = time.Time{}
		return 250 * time.Millisecond
	}
	if p.Sent > 0 {
		clock.activeUntil = now.Add(time.Second)
		if p.refilled || p.Sent >= groupSize {
			return 0
		}
	}
	if now.Before(clock.activeUntil) {
		return 40 * time.Millisecond
	}
	return 250 * time.Millisecond
}

func (d *consumer) run(ctx context.Context, watch bool, out io.Writer) error {
	lease, err := lockDir(d.box.root, true)
	if err != nil {
		return err
	}
	defer lease.Close()
	current, err := openBox(d.box.root)
	if err != nil {
		return err
	}
	if current.active != d.box.active || current.binding != d.box.binding || current.grouped != d.box.grouped {
		return errBound
	}
	if d.emitCheckpoints {
		if !d.box.receiptCheckpoint {
			return errSource
		}
		d.checkpoints = json.NewEncoder(out)
		defer func() { d.checkpoints = nil }()
		if err := d.publish(ctx, checkpointPageResult{}); err != nil {
			return err
		}
	}
	var last progress
	var clock scanClock
	first := true
	for {
		p, err := d.pass(ctx, watch)
		if err != nil {
			return err
		}
		if !d.emitCheckpoints && (first || p != last || p.Sent > 0) {
			if err = json.NewEncoder(out).Encode(p); err != nil {
				return err
			}
		}
		last, first = p, false
		if !watch {
			if d.transport != nil && (p.Pending > 0 || p.Held > 0) {
				return errors.New("outbox contains unconfirmed submissions")
			}
			return nil
		}
		now := time.Now()
		if err = waitUntil(ctx, now.Add(clock.delay(now, d.box.grouped, p))); err != nil {
			return err
		}
		d.observe("poll", now)
	}
}

func runOutbox(ctx context.Context, args []string) error {
	usage := errors.New("usage: gateway outbox init|enqueue|enqueue-group|ingest|drain|show|retry|status|checkpoint|rotate -dir PATH [flags]")
	if len(args) == 0 {
		return usage
	}
	op := args[0]
	fs := flag.NewFlagSet("outbox "+op, flag.ContinueOnError)
	dir := fs.String("dir", "", "absolute private outbox path")
	var identity, base, id, file, previous, addresses, source, separate string
	var rate, startRate, limit, window, ahead int
	var dwell, capacityWait, flushAfter time.Duration
	var watch, grouped, timings, advance, finishCurrent, emitCheckpoints bool
	if op == "init" || op == "ingest" {
		fs.Func("source-id", "stable UUID of the retained input stream", func(id string) error {
			if !validMessage(id) {
				return errSource
			}
			source = id
			return nil
		})
	}
	switch op {
	case "init", "drain", "rotate":
		if op == "init" {
			fs.Func("separate-from", "require indexed storage on a different filesystem from this private source directory", func(dir string) error {
				if dir == "" || separate != "" {
					return errQueuePlacement
				}
				separate = dir
				return nil
			})
			fs.IntVar(&limit, "max-pending", defaultPending, "maximum unconfirmed reviews, including held entries (8 to 4096)")
			fs.BoolVar(&grouped, "grouped", false, "use transactional group commits")
		}
		if op == "rotate" {
			fs.StringVar(&previous, "previous", "", "current client certificate SHA-256 fingerprint")
		}
		fs.StringVar(&identity, "identity", "", "sender identity directory")
		fs.StringVar(&base, "to", "", "receiver HTTPS origin")
		if op == "drain" {
			fs.StringVar(&addresses, "routes", "", "ordered private gateway addresses for this origin")
			fs.IntVar(&startRate, "start-rate", 0, "initial attempts per second for adaptive pacing (zero for fixed)")
			fs.IntVar(&rate, "rate", 20, "maximum attempts per second")
			fs.BoolVar(&watch, "watch", false, "continue until stopped")
			fs.DurationVar(&flushAfter, "flush-after", defaultFlushAfter, "save grouped replies before a further send would exceed this age (1ms to 1s)")
			fs.BoolVar(&finishCurrent, "finish-current", false, "let the current attempt finish when stopping a watch")
			fs.BoolVar(&emitCheckpoints, "emit-checkpoints", false, "write durable source checkpoints instead of progress counts (requires -advance)")
			fs.BoolVar(&advance, "advance", false, "advance the indexed source checkpoint with saved receipts")
			fs.BoolVar(&timings, "timings", false, "emit private operation timings to stderr")
		}
	case "ingest":
		fs.BoolVar(&timings, "timings", false, "emit private journal timings to stderr")
		fs.IntVar(&window, "window", 0, "soft limit on unconfirmed reviews (zero uses the queue limit)")
		fs.IntVar(&ahead, "max-ahead", 0, "limit source lines beyond the saved checkpoint (requires -window and -source-id, zero disables)")
		fs.DurationVar(&capacityWait, "capacity-wait", 0, "retry a full batch for up to this duration (maximum 1m)")
		fs.DurationVar(&dwell, "wait", defaultGroupWait, "maximum group wait (1ms to 1s)")
	case "enqueue-group":
		fs.StringVar(&file, "batch", "", "private group manifest")
	case "show", "retry", "enqueue":
		fs.StringVar(&id, "id", "", "message ID")
		if op == "enqueue" {
			fs.StringVar(&file, "batch", "", "private evidence file")
		}
	case "checkpoint":
		fs.BoolVar(&advance, "advance", false, "check up to 128 new consecutive receipts and save the position")
	case "status":
	default:
		return usage
	}
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 {
		return usage
	}
	if op == "drain" && !validFlushAfter(flushAfter) {
		return errors.New("-flush-after must be between 1ms and 1s")
	}
	if emitCheckpoints && !advance {
		return errors.New("-emit-checkpoints requires -advance")
	}
	if finishCurrent && !watch {
		return errors.New("-finish-current requires -watch")
	}
	if op == "init" || op == "drain" || op == "rotate" {
		target, err := destination(base)
		if err != nil {
			return err
		}
		cfg, err := loadIdentity(identity, false)
		if err != nil {
			return err
		}
		route := binding(base, cfg)
		if op == "rotate" {
			return rotateSender(*dir, base, previous, route)
		}
		if op == "init" {
			if limit < groupSize || limit > maxPending {
				return errors.New("expected max-pending from 8 through 4096")
			}
			_, err = createSeparatedBox(*dir, route, grouped, limit, source, separate)
			return err
		}
		b, err := openBox(*dir)
		if err != nil {
			return err
		}
		if !b.grouped && flushAfter != defaultFlushAfter {
			return errors.New("-flush-after requires a grouped queue")
		}
		if b.active != route {
			return errBound
		}
		if advance {
			if err := b.enableReceiptCheckpoint(); err != nil {
				return err
			}
		}
		pace, err := newPace(startRate, rate)
		if err != nil {
			return err
		}
		tr, err := deliveryRoutes(cfg, addresses)
		if err != nil {
			return err
		}
		defer tr.CloseIdleConnections()
		d := consumer{emitCheckpoints: emitCheckpoints, box: b, transport: tr, target: target, interval: pace.interval(), pace: pace, finishCurrent: finishCurrent, flushAfter: flushAfter}
		if timings {
			d.timings = json.NewEncoder(os.Stderr)
		}
		err = d.run(ctx, watch, os.Stdout)
		if watch && errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	b, err := openBox(*dir)
	if err != nil {
		return err
	}
	if op == "checkpoint" {
		if advance {
			page, err := b.advanceCheckpoint()
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(page)
		}
		point, err := b.checkpoint()
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(point)
	}
	if op == "status" {
		d := consumer{box: b}
		state, err := d.pass(ctx, false)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(struct {
			progress
			Limit     int `json:"max_pending"`
			Available int `json:"available"`
		}{state, b.limit, max(0, b.limit-state.Pending-state.Held)})
	}
	if op == "ingest" {
		if window != 0 {
			b, err = b.producerWindow(window)
			if err != nil {
				return errors.New("expected a window within queue capacity")
			}
		}
		if ahead != 0 {
			if source == "" {
				return errSource
			}
			if err := b.limitAhead(ahead); err != nil {
				return err
			}
		}
		if timings {
			b.ingestTimings = json.NewEncoder(os.Stderr)
		}
		return b.ingestSource(ctx, os.Stdin, os.Stdout, dwell, capacityWait, source)
	}
	if op == "enqueue-group" {
		data, err := readPrivate(file, 6*maxBody)
		if err != nil {
			return errors.New("cannot read private group manifest")
		}
		rows, err := parseGroup(data)
		if err != nil {
			return errors.New("invalid group manifest")
		}
		saved, err := b.enqueueGroup(rows)
		if err != nil {
			return err
		}
		for i := range saved {
			saved[i].Body = nil
		}
		return json.NewEncoder(os.Stdout).Encode(saved)
	}
	var e entry
	if op == "enqueue" {
		data, err := readPrivate(file, maxBody)
		if err != nil {
			return errors.New("cannot read private evidence file")
		}
		e, err = b.enqueue(id, data)
		if err != nil {
			return err
		}
	} else {
		e, err = b.get(id, op == "retry")
		if err != nil {
			return err
		}
	}
	// Never write the evidence to stdout, including on a held delivery.
	e.Body = nil
	return json.NewEncoder(os.Stdout).Encode(e)
}
