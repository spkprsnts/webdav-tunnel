package tunnel

import (
	"context"
	"encoding/binary"
	"testing"
	"time"
)

// putChunk writes one data chunk the way startWriter does, encrypted with key
// if it is non-nil.
func putChunk(t *testing.T, dav *WebDAV, p *Pipe, dir string, seq int64, data, key []byte) {
	t.Helper()
	b := make([]byte, 9+len(data))
	b[0] = headerData
	binary.BigEndian.PutUint64(b[1:9], uint64(time.Now().UnixNano()))
	copy(b[9:], data)
	if key != nil {
		var err error
		if b, err = encryptChunk(key, b); err != nil {
			t.Fatal(err)
		}
	}
	if err := dav.Put(context.Background(), p.chunkPath(dir, seq), b); err != nil {
		t.Fatal(err)
	}
}

// A pipe without a key that reads an encrypted chunk aborts instead of
// handing the ciphertext to yamux as data.
func TestReaderAbortsOnEncryptedChunkWithoutKey(t *testing.T) {
	setPollTuning(t, 10*time.Millisecond, 20*time.Millisecond, 0, time.Hour)
	_, dav := newCountingDAV(t)
	p := newTestPipe(t, dav)
	key := make([]byte, 32)
	for {
		putChunk(t, dav, p, "s2c", 1, []byte("hello"), key)
		// The nonce is random; retry the 2/256 case where its first byte
		// happens to look like a valid header.
		b, _, _ := dav.Get(context.Background(), p.chunkPath("s2c", 1))
		if b[0] != headerData && b[0] != headerEOF {
			break
		}
	}
	p.startOnce.Do(p.start)
	select {
	case <-p.doneCh:
	case data := <-p.readCh:
		t.Fatalf("encrypted chunk delivered as data: %q", data)
	case <-time.After(3 * time.Second):
		t.Fatal("pipe did not abort")
	}
}

// A pipe with a key that can't decrypt a chunk (plain, or another key) keeps
// retrying but reports it once.
func TestReaderReportsDecryptFailure(t *testing.T) {
	setPollTuning(t, 10*time.Millisecond, 20*time.Millisecond, 0, time.Hour)
	_, dav := newCountingDAV(t)
	p := NewPipe(dav, "sess", "c2s", "s2c", make([]byte, 32))
	if err := p.Init(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopReaders(p) })
	putChunk(t, dav, p, "s2c", 1, []byte("hello"), nil)
	p.startOnce.Do(p.start)
	deadline := time.Now().Add(3 * time.Second)
	for !p.decryptWarned.Load() {
		if time.Now().After(deadline) {
			t.Fatal("decrypt failure not reported")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case data := <-p.readCh:
		t.Fatalf("undecryptable chunk delivered: %q", data)
	default:
	}
}
