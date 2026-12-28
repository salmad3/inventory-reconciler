package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
)

var errSource = errors.New("source checkpoint mismatch: check the source ID, original input and queue")

// One append-only NDJSON source per dedicated journal. The digest covers
// every original byte through the last committed newline, including framing.
type sourcePrefix struct {
	Source string `json:"source_id"`
	Lines  int64  `json:"enqueued_through"`
	Bytes  int64  `json:"prefix_bytes"`
	Digest string `json:"prefix_sha256"`
}

type sourceStatus struct {
	sourcePrefix
	Confirmed int64 `json:"confirmed_through"`
}

func (j journal) savePrefix(mark sourcePrefix) error {
	raw, err := json.Marshal(mark)
	if err != nil {
		return errBox
	}
	return j.meta.Put([]byte("source"), append(j.box.checksum(raw), raw...))
}

func (j journal) prefix() (sourcePrefix, error) {
	raw := j.meta.Get([]byte("source"))
	if raw == nil {
		return sourcePrefix{}, nil
	}
	var p sourcePrefix
	if len(raw) <= sha256.Size || !bytes.Equal(raw[:sha256.Size], j.box.checksum(raw[sha256.Size:])) ||
		json.Unmarshal(raw[sha256.Size:], &p) != nil || !validMessage(p.Source) || !receiptPattern.MatchString(p.Digest) ||
		p.Lines < 0 || p.Bytes < p.Lines || p.Lines == 0 && (p.Bytes != 0 || p.Digest != fingerprint(nil)) {
		return sourcePrefix{}, errBox
	}
	return p, nil
}

// The first outstanding line blocks the entire suffix. Derive the receipt
// frontier from the same snapshot as the enqueue mark, including held rows.
// Re-sync before publishing progress after an earlier uncertain commit.
func (b *outbox) checkpoint() (sourceStatus, error) {
	var status sourceStatus
	err := b.groupTx(true, func(j journal) error {
		mark, err := j.prefix()
		if err != nil {
			return err
		}
		if mark.Source == "" {
			return errSource
		}
		status = sourceStatus{mark, mark.Lines}
		// One distinct ID per source line. A missing pending row must
		// never look like a newly confirmed receipt.
		accounted := int64(j.confirmed.Stats().KeyN)
		err = j.pending.ForEach(func(k, v []byte) error {
			e, err := j.box.decode(j.box.jobs, string(k), v)
			if err != nil || e.SourceLine < 1 || e.SourceLine > mark.Lines {
				return errBox
			}
			accounted++
			status.Confirmed = min(status.Confirmed, e.SourceLine-1)
			return nil
		})
		if err != nil {
			return err
		}
		if accounted != mark.Lines {
			return errBox
		}
		return errReplayOnly
	})
	if err != nil {
		return sourceStatus{}, err
	}
	return status, nil
}

// Validate the retained prefix before making any new row available. A
// byte count alone would silently skip a replaced line of the same length.
func verifyPrefix(ctx context.Context, input *bufio.Reader, mark sourcePrefix) (hash.Hash, error) {
	h := sha256.New()
	var size int64
	for i := int64(0); i < mark.Lines; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := input.ReadSlice('\n')
		if err != nil {
			return nil, errSource
		}
		size += int64(len(raw))
		h.Write(raw)
	}
	if size != mark.Bytes || hex.EncodeToString(h.Sum(nil)) != mark.Digest {
		return nil, errSource
	}
	return h, nil
}
