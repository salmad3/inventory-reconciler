package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const (
	defaultPending = 16
	maxPending     = 4096
)

// Each box belongs to one HTTPS origin and enrolled sender. No keys are
// copied into the queue. The operator owns its directory and all ancestors.
type outbox struct {
	ingestTimings                     *json.Encoder
	root, jobs, done, binding, active string
	journalFile                       os.FileInfo
	volumes                           *storageGuard
	placement                         []byte
	grouped, tracked                  bool
	limit, maxAhead                   int
	windowed, receiptCheckpoint       bool
}

type entry struct {
	ID             string `json:"message_id"`
	Digest         string `json:"digest"`
	Created        int64  `json:"queued_unix_ms"`
	Body           []byte `json:"body,omitempty"`
	State          string `json:"state"`
	Attempts       int    `json:"attempts,omitempty"`
	Unavailable    int    `json:"unavailable_attempts,omitempty"`
	Next           int64  `json:"next_unix_ms,omitempty"`
	Code           int    `json:"http_status,omitempty"`
	Receipt        string `json:"receipt,omitempty"`
	ReceivedAt     int64  `json:"receipt_unix_us,omitempty"`
	SourceLine     int64  `json:"source_line,omitempty"`
	FinalAttemptUS int64  `json:"final_attempt_us,omitempty"`
}

var (
	errFull     = errors.New("outbox full: retain unsaved input and retry after draining")
	errBox      = errors.New("outbox unavailable or inconsistent")
	errBound    = errors.New("outbox origin or client identity mismatch")
	errReuse    = errors.New("message ID already bound to different bytes")
	errDraining = errors.New("outbox already has a consumer")
)

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return errBox
	}
	defer f.Close()
	if f.Sync() != nil {
		return errBox
	}
	return nil
}

// Publish only complete records. If the directory sync fails, the caller
// must retry using the same message ID, even if the rename was visible.
func publish(dir, name string, data []byte) error {
	f, err := os.CreateTemp(dir, ".stage-")
	if err != nil {
		return errBox
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closed := f.Close(); err != nil || closed != nil {
		return errBox
	}
	if os.Rename(f.Name(), filepath.Join(dir, name)) != nil {
		return errBox
	}
	return syncDir(dir)
}

func newBox(dir, binding string) (*outbox, error) {
	return createBox(dir, binding, false, defaultPending)
}

func createBox(dir, binding string, grouped bool, limit int) (*outbox, error) {
	return createSourceBox(dir, binding, grouped, limit, "")
}

func createSourceBox(dir, binding string, grouped bool, limit int, source string) (*outbox, error) {
	return createSeparatedBox(dir, binding, grouped, limit, source, "")
}

func createSeparatedBox(dir, binding string, grouped bool, limit int, source, other string) (*outbox, error) {
	var placement []byte
	if other != "" {
		if source == "" {
			return nil, errSource
		}
		var err error
		placement, err = queuePlacement(filepath.Dir(dir), other)
		if err != nil {
			return nil, err
		}
	}
	if source != "" && (!grouped || !validMessage(source)) {
		return nil, errSource
	}
	if limit < groupSize || limit > maxPending || !filepath.IsAbs(dir) || !receiptPattern.MatchString(binding) || os.Mkdir(dir, 0700) != nil {
		return nil, errBox
	}
	for _, n := range []string{"pending", "confirmed"} {
		if os.Mkdir(filepath.Join(dir, n), 0700) != nil {
			return nil, errBox
		}
	}
	if publish(dir, ".gitignore", []byte("*\n")) != nil {
		return nil, errBox
	}
	if grouped && initGroup(dir, binding, source, placement) != nil {
		return nil, errBox
	}
	if publishRoute(dir, binding, binding, grouped, source != "", limit, placement) != nil || syncDir(filepath.Dir(dir)) != nil {
		return nil, errBox
	}
	return openBox(dir)
}

func openBox(dir string) (*outbox, error) {
	b := &outbox{root: dir, jobs: filepath.Join(dir, "pending"), done: filepath.Join(dir, "confirmed")}
	if !filepath.IsAbs(dir) || !private(dir, true) || !private(b.jobs, true) || !private(b.done, true) {
		return nil, errBox
	}
	pin, err := readPrivate(filepath.Join(dir, "route"), 197+maxPlacement)
	isolated := len(pin) > 197 && pin[128] == 'I'
	if err != nil || (!isolated && len(pin) != 192 && len(pin) != 193 && len(pin) != 197) || !receiptPattern.Match(pin[:64]) || !receiptPattern.Match(pin[64:128]) || fingerprint(pin[:len(pin)-64]) != string(pin[len(pin)-64:]) {
		return nil, errBox
	}
	// Earlier routes only stored a mode. Preserve existing entries above
	// the default cap and permit retries while the excess drains.
	b.limit = defaultPending
	if len(pin) > 192 {
		b.tracked = isolated || len(pin) == 197 && pin[128] == 'S'
		b.grouped = pin[128] == 'G' || b.tracked
		if !b.grouped && (len(pin) != 197 || pin[128] != 'F') {
			return nil, errBox
		}
	}
	if len(pin) >= 197 {
		b.limit = int(binary.BigEndian.Uint32(pin[129:133]))
		if b.limit < groupSize || b.limit > maxPending {
			return nil, errBox
		}
	}
	store := filepath.Join(dir, groupFile)
	if b.grouped {
		b.journalFile, err = os.Lstat(store)
		if err != nil || !privateInfo(b.journalFile, false) {
			return nil, errBox
		}
	} else if _, err = os.Lstat(store); !errors.Is(err, os.ErrNotExist) {
		return nil, errBox
	}
	if isolated {
		if err := b.guardQueue(pin[133 : len(pin)-64]); err != nil {
			return nil, err
		}
	}
	b.binding, b.active = string(pin[:64]), string(pin[64:128])
	return b, nil
}

// Keep the record namespace stable across an explicit certificate rollover.
// The old certificate fingerprint and the same origin must identify the
// current route. The operator verifies both grants refer to the same partner.
func writeRoute(dir, namespace, route string, grouped, tracked bool, limit int) error {
	return publishRoute(dir, namespace, route, grouped, tracked, limit, nil)
}

func publishRoute(dir, namespace, route string, grouped, tracked bool, limit int, placement []byte) error {
	mode := byte('F')
	if len(placement) > 0 {
		mode = 'I'
	} else if tracked {
		// Older writers must reject this route instead of bypassing the cursor.
		mode = 'S'
	} else if grouped {
		mode = 'G'
	}
	raw := append([]byte(namespace+route), mode)
	raw = binary.BigEndian.AppendUint32(raw, uint32(limit))
	raw = append(raw, placement...)
	return publish(dir, "route", append(raw, fingerprint(raw)...))
}

func rotateSender(dir, base, previous, route string) error {
	if !receiptPattern.MatchString(previous) || !private(dir, true) {
		return errBound
	}
	lease, err := lockDir(dir, true)
	if err != nil {
		return err
	}
	defer lease.Close()
	b, err := openBox(dir)
	if err != nil {
		return err
	}
	if b.active != routeFor(base, previous) {
		return errBound
	}
	return publishRoute(dir, b.binding, route, b.grouped, b.tracked, b.limit, b.placement)
}

// A separate consumer lease allows enqueue while delivery is blocked.
// Closing a descriptor releases its lock, including after process death.
func lockDir(dir string, exclusiveConsumer bool) (*os.File, error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, errBox
	}
	flags := syscall.LOCK_EX
	if exclusiveConsumer {
		flags |= syscall.LOCK_NB
	}
	if err = syscall.Flock(int(f.Fd()), flags); err != nil {
		f.Close()
		if exclusiveConsumer && errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errDraining
		}
		return nil, errBox
	}
	return f, nil
}

// The checksum detects torn or misplaced files. The operating system must
// protect this directory against intentional alteration and rollback.
func (b *outbox) checksum(data []byte) []byte {
	h := sha256.New()
	h.Write([]byte("review-outbox-v1\x00"))
	h.Write([]byte(b.binding))
	h.Write(data)
	return h.Sum(nil)
}

func (b *outbox) save(dir string, e entry) error {
	raw, err := json.Marshal(e)
	if err != nil {
		return errBox
	}
	return publish(dir, e.ID, append(b.checksum(raw), raw...))
}

func (b *outbox) read(dir, id string) (entry, error) {
	if !validMessage(id) {
		return entry{}, errBox
	}
	path := filepath.Join(dir, id)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return entry{}, os.ErrNotExist
	}
	data, err := readPrivate(path, 2*maxBody)
	if err != nil {
		return entry{}, errBox
	}
	return b.decode(dir, id, data)
}

// decodePending handles large canonical envelopes without making the JSON
// scanner traverse the entire base64 field. The metadata must round-trip
// exactly, with the body at its original field boundary. Any other spelling
// goes through the ordinary decoder. Both checksums remain mandatory.
func decodePending(raw []byte) (entry, bool) {
	const metadataLimit = 256
	const marker = `,"body":"`
	if len(raw) < 1024 {
		return entry{}, false
	}
	head, tail, found := bytes.Cut(raw, []byte(marker))
	if !found {
		return entry{}, false
	}
	body, end, found := bytes.Cut(tail, []byte{'"'})
	if !found || !bytes.HasPrefix(end, []byte(`,"state":`)) || len(head)+len(end) > metadataLimit ||
		len(body) > base64.StdEncoding.EncodedLen(maxBody) || bytes.IndexByte(body, '\r') >= 0 || bytes.IndexByte(body, '\n') >= 0 {
		return entry{}, false
	}
	var buf [metadataLimit]byte
	metadata := append(append(buf[:0], head...), end...)
	var e entry
	if json.Unmarshal(metadata, &e) != nil || e.Body != nil {
		return entry{}, false
	}
	canonical, err := json.Marshal(&e)
	if err != nil || !bytes.Equal(metadata, canonical) {
		return entry{}, false
	}
	e.Body = make([]byte, base64.StdEncoding.DecodedLen(len(body)))
	n, err := base64.StdEncoding.Strict().Decode(e.Body, body)
	if err != nil {
		return entry{}, false
	}
	e.Body = e.Body[:n]
	return e, true
}

func unmarshalEntry(raw []byte) (entry, error) {
	if e, ok := decodePending(raw); ok {
		return e, nil
	}
	var e entry
	err := json.Unmarshal(raw, &e)
	return e, err
}

func (b *outbox) decode(dir, id string, data []byte) (entry, error) {
	if len(data) > 2*maxBody || len(data) <= sha256.Size {
		return entry{}, errBox
	}
	sum, raw := data[:sha256.Size], data[sha256.Size:]
	if !bytes.Equal(sum, b.checksum(raw)) {
		return entry{}, errBox
	}
	e, err := unmarshalEntry(raw)
	if err != nil || e.ID != id || !receiptPattern.MatchString(e.Digest) || e.Created <= 0 || e.Attempts < 0 {
		return entry{}, errBox
	}
	if e.Unavailable < 0 || e.Unavailable > e.Attempts || (e.Unavailable > 0 && e.Unavailable == e.Attempts && e.Code != 503) {
		return entry{}, errBox
	}
	if dir == b.done {
		if e.State != "confirmed" || len(e.Body) != 0 || !receiptPattern.MatchString(e.Receipt) {
			return entry{}, errBox
		}
	} else if (e.State != "pending" && e.State != "held") || e.Receipt != "" || len(e.Body) < 1 || len(e.Body) > maxBody || fingerprint(e.Body) != e.Digest {
		return entry{}, errBox
	}
	return e, nil
}

// All state transitions run under the short directory lock. Never hold it
// over the network. A synced receipt takes precedence after a crash between
// recording a confirmation and unlinking its original evidence.
func (b *outbox) current(id string) (entry, error) {
	e, err := b.read(b.done, id)
	if errors.Is(err, os.ErrNotExist) {
		return b.read(b.jobs, id)
	}
	if err != nil {
		return entry{}, err
	}
	pending, err := b.read(b.jobs, id)
	if errors.Is(err, os.ErrNotExist) {
		return e, nil
	}
	if err != nil || pending.Digest != e.Digest || syncDir(b.done) != nil {
		return entry{}, errBox
	}
	if err = b.remove(id); err != nil {
		return entry{}, err
	}
	return e, nil
}

func (b *outbox) remove(id string) error {
	if os.Remove(filepath.Join(b.jobs, id)) != nil {
		return errBox
	}
	return syncDir(b.jobs)
}

// Called only under the producer lock. Count held records too. Interrupted
// publication can leave private staging files which never became entries.
func (b *outbox) fileCapacity() error {
	f, err := os.Open(b.jobs)
	if err != nil {
		return errBox
	}
	defer f.Close()
	n := 0
	for {
		names, err := f.Readdirnames(64)
		for _, name := range names {
			if strings.HasPrefix(name, ".stage-") {
				continue
			}
			if !validMessage(name) {
				return errBox
			}
			n++
			if n >= b.limit {
				return errFull
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return errBox
		}
	}
}

func (b *outbox) enqueue(id string, body []byte) (entry, error) {
	if b.grouped {
		entries, err := b.enqueueGroup([]evidence{{id, body}})
		if err != nil {
			return entry{}, err
		}
		return entries[0], nil
	}
	if !validMessage(id) || len(body) == 0 || len(body) > maxBody {
		return entry{}, errBox
	}
	lock, err := lockDir(b.jobs, false)
	if err != nil {
		return entry{}, err
	}
	defer lock.Close()
	digest := fingerprint(body)
	old, err := b.current(id)
	if err == nil {
		if old.Digest != digest {
			return entry{}, errReuse
		}
		dir := b.jobs
		if old.State == "confirmed" {
			dir = b.done
		}
		return old, syncDir(dir)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return entry{}, err
	}
	if err := b.fileCapacity(); err != nil {
		return entry{}, err
	}
	e := entry{ID: id, Body: body, Digest: digest, State: "pending", Created: time.Now().UnixMilli()}
	return e, b.save(b.jobs, e)
}

func (b *outbox) get(id string, retry bool) (entry, error) {
	if b.grouped {
		return b.groupGet(id, retry)
	}
	lock, err := lockDir(b.jobs, false)
	if err != nil {
		return entry{}, err
	}
	defer lock.Close()
	e, err := b.current(id)
	if err != nil || !retry {
		return e, err
	}
	if err := e.release(); err != nil {
		return entry{}, err
	}
	return e, b.save(b.jobs, e)
}

func (e *entry) release() error {
	if e.State != "held" {
		return errors.New("only a held entry may be released")
	}
	e.State, e.Next, e.Code = "pending", 0, 0
	return nil
}

func (b *outbox) finish(e entry, r attempt) error {
	if b.grouped {
		return b.finishGroup([]outcome{{e, r}})
	}
	lock, err := lockDir(b.jobs, false)
	if err != nil {
		return err
	}
	defer lock.Close()
	stored, err := b.current(e.ID)
	if err != nil {
		return errBox
	}
	if err := stored.advance(e, r); err != nil {
		return err
	}
	if stored.State == "confirmed" {
		if err := b.save(b.done, stored); err != nil {
			return err
		}
		return b.remove(e.ID)
	}
	return b.save(b.jobs, stored)
}

func (e *entry) advance(before entry, r attempt) error {
	if e.State != "pending" || e.Digest != before.Digest || e.Attempts != before.Attempts || e.ID != before.ID {
		return errBox
	}
	e.Attempts++
	// Preserve saved 503s through later transport errors, refusals and
	// restarts. Only the last response controls delivery and retry timing.
	if r.code == 503 {
		e.Unavailable++
	}
	e.Next, e.Code = 0, r.code
	if r.err == nil {
		if (r.code != 200 && r.code != 201) || r.ack.Message != e.ID || !receiptPattern.MatchString(r.ack.Receipt) {
			return errReply
		}
		e.Body, e.State, e.Receipt = nil, "confirmed", r.ack.Receipt
		e.ReceivedAt = r.receivedAt
		e.FinalAttemptUS = r.elapsedUS
		return nil
	}
	if !r.retry {
		e.State = "held"
	} else {
		exponent := min(e.Attempts-1, 7)
		if r.handshakeClosed && r.code == 0 {
			exponent = min(exponent, handshakeBackoff)
		}
		e.Next = time.Now().Add(retryDelay(exponent, r.wait)).UnixMilli()
	}
	return nil
}
