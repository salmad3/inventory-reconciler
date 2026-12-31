package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"
)

func TestIngestSamplesOnlySuccessfulGroups(t *testing.T) {
	b := sourceBox(t, 2)
	var events bytes.Buffer
	b.ingestTimings = json.NewEncoder(&events)
	data := sourceLines(t, 1, 2)
	check(t, feed(t, b, data, io.Discard))
	if err := feed(t, b, append(data, sourceLines(t, 3)...), io.Discard); err != errFull {
		t.Fatal(err)
	}
	var point ingestSample
	check(t, json.Unmarshal(events.Bytes(), &point))
	if point.Rows != 2 || point.Refusals != 0 || point.End <= 0 || point.Access < 0 || point.Commit < 0 || point.Prior < 0 {
		t.Fatal(point)
	}
	var fields map[string]any
	check(t, json.Unmarshal(events.Bytes(), &fields))
	for k, v := range fields {
		switch k {
		case "rows", "ended_unix_us", "refusals", "prior_us", "access_us", "commit_us":
		default:
			t.Fatal("unexpected diagnostic field", k)
		}
		if _, ok := v.(float64); !ok {
			t.Fatal("non-numeric diagnostic")
		}
	}
}

func TestProducerWindowsCountOnlyCompleteGroups(t *testing.T) {
	var first, second bytes.Buffer
	enc := json.NewEncoder(&first)
	check(t, enc.Encode(ingestSample{Rows: 3, End: 4999999, Access: 24000, Commit: 12000, Prior: 16000, Refusals: 2}))
	first.WriteString("{")
	enc = json.NewEncoder(&second)
	check(t, enc.Encode(ingestSample{Rows: 2, End: 5000000, Access: 8000, Commit: 31000}))
	check(t, enc.Encode(ingestSample{Rows: 1, End: 5000001, Access: 2000, Commit: 3000}))
	var samples producerSamples
	check(t, samples.add(first.Bytes()))
	check(t, samples.add(second.Bytes()))
	got := producerWindows([]*checkpointTrace{{writes: samples}}, time.Unix(0, 0))
	if len(got) != 2 || got[0].Rows != 3 || got[0].Refusals != 2 || got[0].PriorUS != 16000 || got[5].Rows != 3 || got[5].Groups != 2 || got[5].AccessUS != 10000 || got[5].CommitUS != 34000 {
		t.Fatal(got)
	}
	for _, line := range []string{"bad", "{}", "{\"rows\":9,\"ended_unix_us\":1}", "{\"rows\":1,\"ended_unix_us\":1,\"access_us\":-1}"} {
		if samples.add([]byte(line+"\n")) == nil {
			t.Fatal("malformed sample accepted")
		}
	}
}

type producerSamples []ingestSample

// A source with the same limit at both ends waits for the receipt before
// handing off another line. Even out-of-order replies cannot make the
// journal fuller than the suffix beyond the last verified receipt.
func (src *checkpointTrace) auditProducer() (int, error) {
	missing, refused := src.rows, false
	for _, sample := range src.writes {
		refused = refused || sample.Refusals != 0
		missing -= sample.Rows
	}
	// Each killed process can have one commit between sync and reporting.
	// A producer that timed out loses its trace and already fails the trial.
	if missing < 0 || (src.timeouts == 0 && missing > src.restarts*min(src.window, groupSize)) {
		return max(0, missing), errors.New("producer timing coverage disagrees with retained input")
	}
	if src.feed != nil && src.feed.limit == src.window && refused {
		return missing, errors.New("journal refused work within the upstream limit")
	}
	return missing, nil
}

func TestProducerAuditDistinguishesSourceAndJournalLimits(t *testing.T) {
	src := &checkpointTrace{rows: 8, window: 4, feed: &feedWindow{limit: 4}}
	src.writes = producerSamples{{Rows: 4}, {Rows: 4, Refusals: 1}}
	if _, err := src.auditProducer(); err == nil {
		t.Fatal("a matched window should stop before sending a full journal more work")
	}
	src.feed.limit = 5
	missing, err := src.auditProducer()
	check(t, err)
	if missing != 0 {
		t.Fatal("reported missing rows for a complete trace")
	}
	src.writes = src.writes[:1]
	if _, err := src.auditProducer(); err == nil {
		t.Fatal("unexplained missing rows")
	}
	src.restarts = 1
	missing, err = src.auditProducer()
	check(t, err)
	if missing != 4 {
		t.Fatal("lost track of the interrupted batch")
	}
	src.rows++
	if _, err := src.auditProducer(); err == nil {
		t.Fatal("allowed an interruption to hide more than one group")
	}
	src.rows = 3
	if _, err := src.auditProducer(); err == nil {
		t.Fatal("counted more than the retained input")
	}
}

// Each process gets its own buffer. A killed producer can lose the last
// diagnostic even if the journal already contains its complete commit.
func (s *producerSamples) add(raw []byte) error {
	for line := range bytes.Lines(raw) {
		if !bytes.HasSuffix(line, []byte{'\n'}) {
			break
		}
		var v ingestSample
		if json.Unmarshal(line, &v) != nil || v.Rows < 1 || v.Rows > groupSize || v.End <= 0 ||
			v.Prior < 0 || v.Refusals < 0 || v.Access < 0 || v.Commit < 0 {
			return errors.New("invalid producer timing")
		}
		*s = append(*s, v)
	}
	return nil
}

type producerWindow struct {
	Rows     int   `json:"rows"`
	Groups   int   `json:"groups"`
	Refusals int   `json:"refusals"`
	PriorUS  int64 `json:"prior_us"`
	AccessUS int64 `json:"access_us"`
	CommitUS int64 `json:"commit_us"`
}

func producerWindows(sources []*checkpointTrace, start time.Time) map[int64]producerWindow {
	windows := make(map[int64]producerWindow)
	for _, src := range sources {
		for _, v := range src.writes {
			bucket := max(int64(0), v.End-start.UnixMicro()) / 5_000_000 * 5
			w := windows[bucket]
			w.Groups++
			w.Rows += v.Rows
			w.Refusals += v.Refusals
			w.PriorUS += v.Prior
			w.AccessUS += v.Access
			w.CommitUS += v.Commit
			windows[bucket] = w
		}
	}
	return windows
}
