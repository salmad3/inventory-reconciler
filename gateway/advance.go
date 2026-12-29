package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

// Only a checkpoint reader advances this position. Writers and consumers
// commit the source line mapping and the receipt, respectively.
const checkpointPage = 128
const indexedNamespace = "/source-lines-v1"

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

func (b *outbox) advanceCheckpoint() (checkpointPageResult, error) {
	var result checkpointPageResult
	err := b.groupTx(true, func(j journal) error {
		if j.lines == nil {
			return errors.New("bounded polling requires a new indexed source queue. Use checkpoint without -advance for this queue")
		}
		mark, err := j.prefix()
		if err != nil {
			return err
		}
		after, err := j.checked(mark)
		if err != nil {
			return err
		}
		result = checkpointPageResult{sourceStatus: sourceStatus{mark, after}, After: after}
		var last entry
		for result.Confirmed < mark.Lines && result.Confirmed-after < checkpointPage {
			e, err := j.atLine(result.Confirmed + 1)
			if err != nil {
				return err
			}
			if e.State != "confirmed" {
				break
			}
			last = e
			result.Confirmed++
		}
		if result.Confirmed == after {
			return errReplayOnly
		}
		result.More = result.Confirmed < mark.Lines && result.Confirmed-after == checkpointPage
		return j.meta.Put([]byte("checked"), j.seal(mark.Source, last))
	})
	if err != nil {
		return checkpointPageResult{}, err
	}
	return result, nil
}
