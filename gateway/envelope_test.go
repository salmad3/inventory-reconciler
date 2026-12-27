package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"reflect"
	"testing"
)

func checkDecoder(t *testing.T, raw []byte) bool {
	t.Helper()
	got, ok := decodePending(raw)
	if !ok {
		return false
	}
	var reference entry
	if json.Unmarshal(raw, &reference) != nil || !reflect.DeepEqual(got, reference) {
		t.Fatal("journal decoder diverged from encoding/json")
	}
	return true
}

func TestPendingEncodingIsCompatible(t *testing.T) {
	for _, n := range []int{0, 1, 512, 1024, 4095, 4096, 4097, maxBody} {
		body := bytes.Repeat([]byte{0xff}, n)
		value := entry{ID: uuid(n + 1), Digest: fingerprint(body), Body: body, State: "pending", Attempts: 7, Created: 1, Next: 4, Code: 503}
		raw, err := json.Marshal(value)
		check(t, err)
		if checkDecoder(t, raw) != (len(raw) >= 1024) {
			t.Fatal("unexpected decoding path", n)
		}
		got, err := unmarshalEntry(raw)
		check(t, err)
		clear(raw)
		if !bytes.Equal(got.Body, body) || got.Attempts != 7 || got.Code != 503 {
			t.Fatal("entry changed after transaction")
		}
	}
}

func TestRejectNonCanonicalFastPath(t *testing.T) {
	raw, err := json.Marshal(entry{ID: uuid(1), Digest: fingerprint([]byte("fixture")), Body: bytes.Repeat([]byte("data"), 256), State: "pending", Created: 1})
	check(t, err)
	for _, bad := range [][]byte{
		bytes.Replace(raw, []byte(`,"state":`), []byte(`,"body":null,"state":`), 1),
		bytes.Replace(raw, []byte(`,"state":`), []byte(`,"State":`), 1),
		bytes.Replace(raw, []byte("ZGF0"), []byte("ZG\r0"), 1),
		bytes.Replace(raw, []byte("ZGF0"), []byte("ZG\n0"), 1),
		bytes.Replace(raw, []byte("ZGF0"), []byte("ZG!0"), 1),
		append(bytes.Clone(raw), ' '),
	} {
		if _, ok := decodePending(bad); ok {
			t.Fatal("unexpected fast path")
		}
		var ref entry
		err := json.Unmarshal(bad, &ref)
		got, decodeErr := unmarshalEntry(bad)
		if (err == nil) != (decodeErr == nil) || (err == nil && !reflect.DeepEqual(got, ref)) {
			t.Fatal("changed compatibility path")
		}
	}
	box := outbox{binding: "binding"}
	sum := sha256.Sum256(append([]byte("review-outbox-v1\x00binding"), raw...))
	if !bytes.Equal(box.checksum(raw), sum[:]) {
		t.Fatal("incompatible checksum")
	}
}

// Keep the large field intact while mutating its boundaries. Otherwise
// shrinking a test case can bypass the optimized decoder entirely.
func FuzzPendingEnvelope(f *testing.F) {
	const prefix = `{"message_id":"id","digest":"d","queued_unix_ms":1,"body":"`
	const suffix = `","state":"pending"}`
	for _, ending := range []string{suffix, `","body":null,"state":"pending"}`, `","state":"held","attempts":3}`, `","state":"pending","extra":1}`} {
		f.Add(prefix, "ZGF0", ending)
	}
	f.Add(prefix, "ZG\n0", suffix)
	padding := bytes.Repeat([]byte("ZGF0"), 256)
	f.Fuzz(func(t *testing.T, head, fragment, end string) {
		raw := append([]byte(head), padding...)
		raw = append(raw, fragment...)
		raw = append(raw, end...)
		checkDecoder(t, raw)
	})
}
