package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

// Indexed queues let the consumer and the checkpoint reader share one
// verified prefix. Either writer must validate the last saved receipt.
const checkpointPage = 128
const indexedNamespace = "/source-lines-v1"

// Retain the capacity exit code even if every pending slot is free.
type checkpointLimit struct{}

var errCheckpointLimit = checkpointLimit{}

func (checkpointLimit) Error() string {
	return "source limit reached. Retain the input, run checkpoint -advance and check the first unconfirmed line"
}

func (checkpointLimit) Unwrap() error { return errFull }

func lineKey(line int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(line))
}

func (j journal) indexLine(e entry) error {
	if j.lines == nil {
		return nil
	}
	key := lineKey(e.SourceLine)
	if e.SourceLine <= 0 || j.lines.Get(key) != nil {
		return errBox
	}
	return j.lines.Put(key, []byte(e.ID))
}

func (j journal) atLine(n int64) (entry, error) {
	e, err := j.current(string(j.lines.Get(lineKey(n))))
	if err != nil || e.SourceLine != n {
		return entry{}, errBox
	}
	return e, nil
}

func (j journal) seal(source string, e entry) []byte {
	data := append([]byte("checked-v1\x00"+source), lineKey(e.SourceLine)...)
	data = append(data, e.ID...)
	data = append(data, e.Receipt...)
	return append(lineKey(e.SourceLine), j.box.checksum(data)...)
}

// Recheck the boundary receipt on every poll, including an idle poll.
// The full checkpoint still reads and validates the complete history.
func (j journal) checked(mark sourcePrefix) (int64, error) {
	raw := j.meta.Get([]byte("checked"))
	if len(raw) != 8+sha256.Size {
		return 0, errBox
	}
	n := int64(binary.BigEndian.Uint64(raw))
	if n < 0 || n > mark.Lines {
		return 0, errBox
	}
	var e entry
	if n > 0 {
		var err error
		e, err = j.atLine(n)
		if err != nil || e.State != "confirmed" {
			return 0, errBox
		}
	}
	if !bytes.Equal(raw, j.seal(mark.Source, e)) {
		return 0, errBox
	}
	return n, nil
}

type checkpointPageResult struct {
	sourceStatus
	After int64 `json:"checked_after"`
	More  bool  `json:"page_full"`
}

func (j journal) checkpointStart() (checkpointPageResult, error) {
	if j.lines == nil {
		return checkpointPageResult{}, errors.New("bounded polling requires a new indexed source queue. Use checkpoint without -advance for this queue")
	}
	mark, err := j.prefix()
	if err != nil {
		return checkpointPageResult{}, err
	}
	after, err := j.checked(mark)
	if err != nil {
		return checkpointPageResult{}, err
	}
	return checkpointPageResult{sourceStatus: sourceStatus{mark, after}, After: after}, nil
}

func (b *outbox) requireCheckpoint() error {
	if !b.tracked {
		return errSource
	}
	return b.groupTx(false, func(j journal) error {
		_, err := j.checkpointStart()
		return err
	})
}

func (b *outbox) enableReceiptCheckpoint() error {
	err := b.requireCheckpoint()
	b.receiptCheckpoint = err == nil
	return err
}

func (b *outbox) limitAhead(lines int) error {
	if !b.windowed || lines < b.limit || lines > maxPending {
		return errors.New("expected -window and a -max-ahead between the window and 4096")
	}
	if err := b.requireCheckpoint(); err != nil {
		return err
	}
	b.maxAhead = lines
	return nil
}

// No progress means a poll can roll back its empty write. A consumer
// must still commit any outcomes it saved behind a gap.
func (j journal) advancePage() (checkpointPageResult, error) {
	result, err := j.checkpointStart()
	if err != nil {
		return checkpointPageResult{}, err
	}
	var last entry
	for result.Confirmed < result.Lines && result.Confirmed-result.After < checkpointPage {
		e, err := j.atLine(result.Confirmed + 1)
		if err != nil {
			return checkpointPageResult{}, err
		}
		if e.State != "confirmed" {
			break
		}
		last = e
		result.Confirmed++
	}
	if result.Confirmed == result.After {
		return result, nil
	}
	result.More = result.Confirmed < result.Lines && result.Confirmed-result.After == checkpointPage
	return result, j.meta.Put([]byte("checked"), j.seal(result.Source, last))
}

func (b *outbox) advanceCheckpoint() (checkpointPageResult, error) {
	var result checkpointPageResult
	err := b.groupTx(true, func(j journal) error {
		var err error
		result, err = j.advancePage()
		if err == nil && result.Confirmed == result.After {
			return errReplayOnly
		}
		return err
	})
	if err != nil {
		return checkpointPageResult{}, err
	}
	return result, nil
}
