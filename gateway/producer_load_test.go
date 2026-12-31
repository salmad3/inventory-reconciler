package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

const producerRows = 64 * participants

type producerDrill struct {
	*service
	identities []string
	bodies     [][]byte
	journal    string
	queues     [participants]string
	expired    bool
}

// Use real pipes, journal locks and process exits. A producer killed after
// filling its window loses its output. Its replacement replays the same input.
func (d *service) measureProducers(t *testing.T, identities []string, messages io.Reader, journal string) {
	t.Helper()
	t.Log("alternate volume", d.storage.volume)
	raw, err := io.ReadAll(messages)
	check(t, err)
	bodies := bytes.Split(bytes.TrimSuffix(raw, []byte{'\n'}), []byte{'\n'})
	if len(bodies) != producerRows {
		t.Fatal("unexpected source length", len(bodies))
	}
	// Keep the queues alive across both passes. Only a capacity or time
	// limit can trigger recovery, and the first failure still fails the drill.
	drill := producerDrill{service: d, identities: identities, bodies: bodies, journal: journal}
	for peer := range drill.queues {
		drill.queues[peer] = filepath.Join(d.storage.senders, fmt.Sprintf("queue-%d", peer))
	}
	if !t.Run("delivery", drill.run) && drill.expired {
		t.Run("recovery", drill.run)
	}
}

func (d *producerDrill) run(t *testing.T) {
	start := time.Now()
	replay := d.expired
	if replay {
		d.responses = handlerLog{}
		d.start(t)
	}
	defer func() {
		d.stop(t, false)
		if len(d.responses.ends) > 0 {
			bins := map[int]map[string]int{}
			d.responses.windows(t, start, bins, nil)
			raw := d.responses.raw.String()
			t.Log("handler responses", handlerTimes(raw), "new receipts per commit", commitSizes(raw))
			t.Log("refusals by five-second interval", bins)
		}
	}()
	ctx, cancel := context.WithDeadline(t.Context(), start.Add(90*time.Second))
	initialized := false
	bodies := d.bodies
	type source struct {
		drain    loadSender
		producer *exec.Cmd
		output   bytes.Buffer
	}
	sources := make([]source, participants)
	defer func() {
		deadline := ctx.Err() == context.DeadlineExceeded
		cancel()
		exits := map[int]int{}
		for i := range sources {
			s := &sources[i]
			if s.producer != nil && s.producer.Process != nil && s.producer.ProcessState == nil {
				_ = s.producer.Wait()
			}
			if s.producer != nil && s.producer.ProcessState != nil {
				exits[s.producer.ProcessState.ExitCode()]++
			}
		}
		t.Log("producer exits after restart", exits)
		d.expired = initialized && (deadline || exits[75] > 0)
	}()
	for peer, dir := range d.identities {
		s := &sources[peer]
		q := d.queues[peer]
		cmd := func(args ...string) *exec.Cmd {
			c := exec.CommandContext(ctx, d.binary, append([]string{"outbox"}, args...)...)
			c.Env = []string{"GOMAXPROCS=1"}
			return c
		}
		if !replay {
			check(t, cmd("init", "-grouped", "-max-pending", "16", "-dir", q, "-to", "https://"+d.addr, "-identity", dir).Run())
		}
		box, err := openBox(q)
		check(t, err)
		s.drain = loadSender{box: box, dir: dir, slow: true, plan: sourcePlan{Ceiling: 12, Start: 2}}
		var input bytes.Buffer
		for i := peer; i < len(bodies); i += participants {
			check(t, json.NewEncoder(&input).Encode(evidence{uuid(i + 1), bodies[i]}))
		}
		launch := func() {
			s.output.Reset()
			s.producer = cmd("ingest", "-dir", q, "-window", "4", "-capacity-wait", "45s", "-wait", "50ms")
			s.producer.Stdin, s.producer.Stdout = bytes.NewReader(input.Bytes()), &s.output
			check(t, s.producer.Start())
		}
		launch()
		if replay {
			continue
		}
		waitPending(t, ctx, box, 4)
		if peer%2 == 0 {
			check(t, s.producer.Process.Kill())
			if s.producer.Wait() == nil || s.producer.ProcessState.ExitCode() != -1 {
				t.Fatal("producer exited before interruption", peer)
			}
			launch()
		}
	}
	initialized = true
	t.Log("time to start drains", time.Since(start))
	for i := range sources {
		sources[i].drain.start(t, d.service)
		defer sources[i].drain.stop(t, true)
	}
	replies := make([]string, len(bodies))
	for peer := range sources {
		s := &sources[peer]
		if err := s.producer.Wait(); err != nil {
			t.Fatal("producer", peer, err, ctx.Err())
		}
		i := peer
		for s.output.Len() > 0 {
			line, err := s.output.ReadBytes('\n')
			check(t, err)
			var rows []entry
			check(t, json.Unmarshal(line, &rows))
			if len(rows) == 0 || len(rows) > 4 {
				t.Fatal("invalid acknowledgment size", len(rows))
			}
			for _, row := range rows {
				if i >= len(bodies) || row.ID != uuid(i+1) || row.Digest != fingerprint(bodies[i]) || len(row.Body) != 0 {
					t.Fatal("invalid producer acknowledgment", i)
				}
				i += participants
			}
		}
		if i != peer+len(bodies) {
			t.Fatal("missing producer output", peer)
		}
		waitPending(t, ctx, s.drain.box, 0)
		s.drain.stop(t, false)
		for i := peer; i < len(bodies); i += participants {
			e, err := s.drain.box.get(uuid(i+1), false)
			check(t, err)
			if e.State != "confirmed" || len(e.Body) != 0 || e.Digest != fingerprint(bodies[i]) || !receiptPattern.MatchString(e.Receipt) {
				t.Fatal("invalid stored receipt", i)
			}
			replies[i] = e.Receipt
		}
	}
	check(t, ctx.Err())
	elapsed := time.Since(start)
	d.stop(t, false)
	t.Log("producer restart", d.journal, elapsed, string(checkIndex(t, d.site, replies)))
}

func waitPending(t *testing.T, ctx context.Context, box *outbox, want int) {
	t.Helper()
	for {
		check(t, ctx.Err())
		ids, err := box.pendingIDs()
		check(t, err)
		if len(ids) > 4 {
			t.Fatal("producer exceeded its window")
		}
		if len(ids) == want {
			return
		}
		check(t, waitUntil(ctx, time.Now().Add(10*time.Millisecond)))
	}
}
