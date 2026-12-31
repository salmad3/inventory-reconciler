package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	groupFile  = "outbox.db"
	groupSize  = 8
	groupBytes = 4 * maxBody
)

type evidence struct {
	ID   string `json:"message_id"`
	Body []byte `json:"body"`
}

type outcome struct {
	before entry
	result attempt
}

// Parse the manifest before opening the store. Exactly two fields per item,
// with no aliases, duplicate keys, extra assertions or trailing JSON.
func parseGroup(raw []byte) ([]evidence, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	delim := func(d json.Delim) bool { v, err := dec.Token(); return err == nil && v == d }
	if !delim('[') {
		return nil, errBox
	}
	var rows []evidence
	for dec.More() {
		if len(rows) >= groupSize || !delim('{') {
			return nil, errBox
		}
		var row evidence
		for range 2 {
			key, err := dec.Token()
			if err != nil {
				return nil, errBox
			}
			switch key {
			case "message_id":
				if dec.Decode(&row.ID) != nil || !validMessage(row.ID) {
					return nil, errBox
				}
			case "body":
				// JSON unmarshalling into []byte would also accept an integer array.
				tok, err := dec.Token()
				encoded, ok := tok.(string)
				if err != nil || !ok {
					return nil, errBox
				}
				row.Body, err = base64.StdEncoding.Strict().DecodeString(encoded)
				if err != nil || len(row.Body) == 0 || strings.ContainsAny(encoded, "\r\n") {
					return nil, errBox
				}
			default:
				return nil, errBox
			}
		}
		if !delim('}') || row.ID == "" || row.Body == nil {
			return nil, errBox
		}
		rows = append(rows, row)
	}
	if !delim(']') || dec.Decode(new(any)) != io.EOF || len(rows) == 0 {
		return nil, errBox
	}
	return rows, nil
}

func indexedBinding(binding string, placement []byte) string {
	if len(placement) > 0 {
		return binding + indexedNamespace + "/" + fingerprint(placement)
	}
	return binding + indexedNamespace
}

func initGroup(dir, binding, source string, placement []byte) error {
	db, err := bolt.Open(filepath.Join(dir, groupFile), 0600, nil)
	if err != nil {
		return errBox
	}
	defer db.Close()
	return db.Update(func(tx *bolt.Tx) error {
		for _, name := range []string{"pending", "confirmed", "route"} {
			if _, err := tx.CreateBucket([]byte(name)); err != nil {
				return errBox
			}
		}
		meta := tx.Bucket([]byte("route"))
		if err := meta.Put([]byte("namespace"), []byte(binding)); err != nil {
			return err
		}
		if source != "" {
			j := journal{box: &outbox{binding: binding}, meta: meta}
			if _, err := meta.CreateBucket([]byte("lines")); err != nil {
				return err
			}
			// Older binaries must refuse writes that would bypass the index.
			if err := meta.Put([]byte("namespace"), []byte(indexedBinding(binding, placement))); err != nil {
				return err
			}
			if err := meta.Put([]byte("checked"), j.seal(source, entry{})); err != nil {
				return err
			}
			return j.savePrefix(sourcePrefix{Source: source, Digest: fingerprint(nil)})
		}
		return nil
	})
}

var errReplayOnly = errors.New("journal already contains this prefix")

type journal struct {
	box                             *outbox
	pending, confirmed, meta, lines *bolt.Bucket
	modified                        time.Time
}

// Producers and the consumer share a short local lock. Open one handle per
// transaction so a sleeping consumer never keeps a producer out of the DB.
func (b *outbox) groupTx(write bool, fn func(journal) error) error {
	if !b.grouped {
		return errBox
	}
	lock, err := lockDir(b.jobs, false)
	if err != nil {
		return err
	}
	defer lock.Close()
	if !b.storageCurrent() {
		return errQueuePlacement
	}
	path := filepath.Join(b.root, groupFile)
	info, err := os.Lstat(path)
	if err != nil || !b.sameJournal(info) {
		return errBox
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{
		ReadOnly: !write,
		Timeout:  2 * time.Second,
		OpenFile: func(name string, flags int, mode os.FileMode) (*os.File, error) {
			f, err := os.OpenFile(name, flags&^os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, mode)
			if err != nil {
				return nil, err
			}
			if opened, err := f.Stat(); err != nil || !b.sameJournal(opened) {
				f.Close()
				return nil, errBox
			}
			return f, nil
		},
	})
	if err != nil {
		return errBox
	}
	defer db.Close()
	run := db.View
	if write {
		run = db.Update
	}
	err = run(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte("route"))
		j := journal{
			box: b, pending: tx.Bucket([]byte("pending")), confirmed: tx.Bucket([]byte("confirmed")),
			meta: meta, modified: info.ModTime(),
		}
		if j.pending == nil || j.confirmed == nil || meta == nil {
			return errBox
		}
		j.lines = meta.Bucket([]byte("lines"))
		expected := b.binding
		if j.lines != nil {
			if !b.tracked {
				return errBox
			}
			expected = indexedBinding(b.binding, b.placement)
		}
		if string(meta.Get([]byte("namespace"))) != expected || (meta.Get([]byte("source")) != nil) != b.tracked {
			return errBox
		}
		err := fn(j)
		if !b.storageCurrent() {
			return errQueuePlacement
		}
		return err
	})
	// Replays need no new metadata page. After rolling back the empty
	// write, still sync under the queue lock: a previous caller may have
	// observed a failed sync after its records became visible.
	if write && err == errReplayOnly {
		err = db.Sync()
	}
	if err == nil {
		if !b.storageCurrent() {
			return errQueuePlacement
		}
		// The path can change while an old descriptor is still writable.
		// Keep the caller responsible for the input on an uncertain commit.
		if current, statErr := os.Lstat(path); statErr != nil || !b.sameJournal(current) {
			return errBox
		}
	}
	return err
}

// A restored journal can have an identical binding and different receipts.
// Switching files requires a fresh open and reconciliation by the operator.
func (b *outbox) sameJournal(info os.FileInfo) bool {
	return b.journalFile != nil && os.SameFile(info, b.journalFile) && info.Size() > 0 && privateInfo(info, false)
}

func (j journal) current(id string) (entry, error) {
	if !validMessage(id) {
		return entry{}, errBox
	}
	p, c := j.pending.Get([]byte(id)), j.confirmed.Get([]byte(id))
	if p != nil && c != nil {
		return entry{}, errBox
	}
	if c != nil {
		return j.box.decode(j.box.done, id, c)
	}
	if p != nil {
		return j.box.decode(j.box.jobs, id, p)
	}
	return entry{}, os.ErrNotExist
}

func (j journal) save(e entry) error {
	raw, err := json.Marshal(e)
	if err != nil {
		return errBox
	}
	bucket := j.pending
	if e.State == "confirmed" {
		if err := bucket.Delete([]byte(e.ID)); err != nil {
			return errBox
		}
		bucket = j.confirmed
	}
	return bucket.Put([]byte(e.ID), append(j.box.checksum(raw), raw...))
}

func (b *outbox) enqueueGroup(rows []evidence) ([]entry, error) {
	return b.storeRows(rows, false)
}

// Only a windowed stream may commit a shorter, contiguous prefix. The
// atomic manifest and single-row commands never split a transaction.
func (b *outbox) storeRows(rows []evidence, prefix bool) ([]entry, error) {
	return b.storeSourceRows(rows, prefix, sourcePrefix{}, nil, nil)
}

// The cursor and its rows share a transaction. A producer that lost a race
// must reopen the source rather than skipping another writer's input.
func (b *outbox) storeSourceRows(rows []evidence, prefix bool, before sourcePrefix, items []inputRow, wait *capacityWaiter) ([]entry, error) {
	if !b.grouped || len(rows) == 0 || len(rows) > groupSize {
		return nil, errBox
	}
	total := 0
	seen := make(map[string]bool)
	for _, r := range rows {
		total += len(r.Body)
		if !validMessage(r.ID) || seen[r.ID] || len(r.Body) == 0 || len(r.Body) > maxBody || total > groupBytes {
			return nil, errBox
		}
		seen[r.ID] = true
	}
	entries := make([]entry, 0, len(rows))
	err := b.groupTx(true, func(j journal) error {
		if wait != nil {
			// A receipt can land as soon as this transaction releases the lock.
			wait.observed = j.modified
			if b.ingestTimings != nil {
				wait.opened = time.Now()
				defer func() { wait.prepared = time.Now() }()
			}
		}
		mark, err := j.prefix()
		if err != nil {
			return err
		}
		if mark != before || (mark.Source != "" && len(items) != len(rows)) {
			return errSource
		}
		now := time.Now().UnixMilli()
		var fresh []int
		for _, r := range rows {
			digest := fingerprint(r.Body)
			e, err := j.current(r.ID)
			switch {
			case errors.Is(err, os.ErrNotExist):
				e = entry{ID: r.ID, Body: r.Body, Digest: digest, State: "pending", Created: now}
				if mark.Source != "" {
					e.SourceLine = mark.Lines + int64(len(entries)) + 1
				}
				fresh = append(fresh, len(entries))
			case err != nil:
				return err
			case e.Digest != digest:
				return errReuse
			case mark.Source != "":
				return errors.New("duplicate message ID at a new source position")
			}
			entries = append(entries, e)
		}
		// Resolve replays and conflicts first. Count live keys in this same
		// transaction so neither a second producer nor a crash can drift a counter.
		if len(fresh) == 0 {
			return errReplayOnly
		}
		left := b.limit
		c := j.pending.Cursor()
		for k, _ := c.First(); k != nil && left > 0; k, _ = c.Next() {
			left--
		}
		// A later receipt frees a pending slot even when a held line
		// prevents the checkpoint from moving. Bound that suffix too,
		// using the same transaction that will append the new prefix.
		if b.maxAhead > 0 {
			if j.lines == nil || mark.Source == "" {
				return errSource
			}
			checked, err := j.checked(mark)
			if err != nil {
				return err
			}
			room := int64(b.maxAhead) - (mark.Lines - checked)
			if room <= 0 {
				return errCheckpointLimit
			}
			left = int(min(int64(left), room))
		}
		if left < len(fresh) {
			stop := fresh[left]
			if !prefix || stop == 0 {
				return errFull
			}
			// Only an immutable source can wait for a larger prefix here.
			// Resolve every ID first and release the lock before sleeping.
			if mark.Source != "" && wait.waitForBatch() {
				return errFull
			}
			entries = entries[:stop]
			if left == 0 {
				return errReplayOnly
			}
			fresh = fresh[:left]
		}
		for _, i := range fresh {
			if err := j.indexLine(entries[i]); err != nil {
				return err
			}
			if err := j.save(entries[i]); err != nil {
				return err
			}
		}
		if mark.Source != "" {
			next := items[len(entries)-1].prefix
			if next.Source != mark.Source || next.Lines != mark.Lines+int64(len(entries)) || next.Bytes <= mark.Bytes {
				return errSource
			}
			return j.savePrefix(next)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func (b *outbox) groupGet(id string, retry bool) (entry, error) {
	var e entry
	err := b.groupTx(retry, func(j journal) error {
		var err error
		e, err = j.current(id)
		if err != nil || !retry {
			return err
		}
		if err = e.release(); err != nil {
			return err
		}
		return j.save(e)
	})
	return e, err
}

func (b *outbox) finishGroup(results []outcome) error {
	_, err := b.commitOutcomes(results)
	return err
}

type receiptCommit struct {
	page    checkpointPageResult
	more    bool
	retryAt int64
}

// Read the remaining work in the same transaction that frees capacity.
// It is a hint to rescan, never permission to send an unchecked entry.
func (b *outbox) commitOutcomes(results []outcome) (receiptCommit, error) {
	var saved receiptCommit
	if len(results) == 0 || len(results) > groupSize {
		return receiptCommit{}, errBox
	}

	err := b.groupTx(true, func(j journal) error {
		var confirmed bool
		for _, r := range results {
			e, err := j.current(r.before.ID)
			if err != nil {
				return errBox
			}
			if err = e.advance(r.before, r.result); err != nil {
				return err
			}
			if err = j.save(e); err != nil {
				return err
			}
			confirmed = confirmed || e.State == "confirmed"
			// A failed POST always ends the batch. Only its committed
			// deadline can be used to plan a second attempt.
			saved.retryAt = e.Next
		}
		if confirmed && b.receiptCheckpoint {
			var err error
			saved.page, err = j.advancePage()
			if err != nil {
				return err
			}
		}
		key, _ := j.pending.Cursor().First()
		saved.more = key != nil
		return nil
	})
	if err != nil {
		return receiptCommit{}, err
	}
	return saved, nil
}

func (b *outbox) pendingIDs() ([]string, error) {
	view, err := b.snapshot(false)
	return view.ids, err
}

// Producers cannot replace an existing ID. Only the lease holder advances
// pending deliveries, and finishGroup still revalidates each change on disk.
// Bound decoding under the journal lock by both input size and row count.
const (
	prefetchLimit = 8 * groupSize
	prefetchBytes = 512 << 10
)

type pendingView struct {
	ids      []string
	prefix   []entry
	windowed bool
}

// The bbolt value is valid only inside the transaction. JSON decoding
// allocates the owned body directly. No second copy of the envelope survives.
func (v *pendingView) add(j journal, id string, raw []byte) error {
	if raw == nil || j.confirmed.Get([]byte(id)) != nil {
		return errBox
	}
	e, err := j.box.decode(j.box.jobs, id, raw)
	if err != nil {
		return err
	}
	v.prefix = append(v.prefix, e)
	return nil
}

func (b *outbox) snapshot(prefetch bool) (pendingView, error) {
	var view pendingView
	if !b.grouped {
		items, err := os.ReadDir(b.jobs)
		if err != nil {
			return view, errBox
		}
		for _, item := range items {
			if !strings.HasPrefix(item.Name(), ".stage-") {
				view.ids = append(view.ids, item.Name())
			}
		}
		return view, nil
	}
	remaining := prefetchBytes
	view.windowed = prefetch
	err := b.groupTx(false, func(j journal) error {
		return j.visitPending(prefetch && b.receiptCheckpoint, func(id string, raw []byte) error {
			if !validMessage(id) || raw == nil {
				return errBox
			}
			view.ids = append(view.ids, id)
			if prefetch && len(view.prefix) < prefetchLimit {
				if len(raw) > remaining {
					remaining = 0 // Never skip a large row and prefetch its successor.
					return nil
				}
				remaining -= len(raw)
				return view.add(j, id, raw)
			}
			return nil
		})
	})
	return view, err
}

func (j journal) visitPending(prioritize bool, appendRow func(string, []byte) error) error {
	// A UUID can sort after thousands of later lines. Give the next
	// group at the checkpoint first access to the same prefetch budget.
	// The index only chooses order. It never authorizes a send or a skip.
	var first map[string]bool
	if key, _ := j.pending.Cursor().First(); key != nil && prioritize {
		page, err := j.checkpointStart()
		if err != nil {
			return err
		}
		first = make(map[string]bool, groupSize)
		for offset := int64(1); offset <= min(groupSize, page.Lines-page.Confirmed); offset++ {
			id := string(j.lines.Get(lineKey(page.Confirmed + offset)))
			if !validMessage(id) || first[id] {
				return errBox
			}
			if raw := j.pending.Get([]byte(id)); raw != nil {
				if err := appendRow(id, raw); err != nil {
					return err
				}
				first[id] = true
			} else if j.confirmed.Get([]byte(id)) == nil {
				return errBox
			}
		}
	}
	return j.pending.ForEach(func(key, raw []byte) error {
		if first[string(key)] {
			return nil
		}
		return appendRow(string(key), raw)
	})
}

func (v *pendingView) next(b *outbox) ([]entry, error) {
	if len(v.ids) == 0 {
		return nil, errBox
	}
	n := 1
	if b.grouped {
		n = min(groupSize, len(v.ids))
	}
	if !v.windowed {
		ids := v.ids[:n]
		v.ids = v.ids[n:]
		return b.readBatch(ids)
	}
	if len(v.prefix) < n {
		// Complete a short window in one transaction. A batch may contain
		// large records, but only read ahead when starting a fresh window.
		have := len(v.prefix)
		limit := n
		if have == 0 {
			limit = min(prefetchLimit, len(v.ids))
		}
		entries := make([]entry, have, limit)
		copy(entries, v.prefix)
		v.prefix = entries
		err := b.groupTx(false, func(j journal) error {
			remaining := prefetchBytes
			for i := have; i < limit; i++ {
				id := v.ids[i]
				raw := j.pending.Get([]byte(id))
				if i >= n && len(raw) > remaining {
					break
				}
				if err := v.add(j, id, raw); err != nil {
					return err
				}
				remaining -= len(raw)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	v.ids = v.ids[n:]
	rows := v.prefix[:n:n]
	v.prefix = v.prefix[n:]
	if len(v.prefix) == 0 {
		v.prefix = nil
	}
	return rows, nil
}

func (b *outbox) readBatch(ids []string) ([]entry, error) {
	if len(ids) == 0 || len(ids) > groupSize {
		return nil, errBox
	}
	if !b.grouped {
		if len(ids) != 1 {
			return nil, errBox
		}
		e, err := b.get(ids[0], false)
		return []entry{e}, err
	}
	rows := make([]entry, 0, len(ids))
	err := b.groupTx(false, func(j journal) error {
		for _, id := range ids {
			e, err := j.current(id)
			if err != nil {
				return err
			}
			rows = append(rows, e)
		}
		return nil
	})
	return rows, err
}
