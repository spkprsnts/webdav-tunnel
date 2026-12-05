package tunnel

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/libp2p/go-yamux/v5"
	"golang.org/x/net/webdav"
)

func testFrame(typ byte, stream uint32, body []byte) []byte {
	f := make([]byte, yamuxHeaderSize, yamuxHeaderSize+len(body))
	f[1] = typ
	binary.BigEndian.PutUint32(f[4:8], stream)
	if typ == yamuxTypeData {
		binary.BigEndian.PutUint32(f[8:12], uint32(len(body)))
	} else {
		binary.BigEndian.PutUint32(f[8:12], 12345) // window delta, ping id…
	}
	return append(f, body...)
}

type tagged struct {
	stream uint32
	frame  []byte
}

// Frames come out whole and in order whatever the write boundaries.
func TestFrameSplitter(t *testing.T) {
	var in []tagged
	var all []byte
	for i := 0; i < 200; i++ {
		var f []byte
		id := uint32(1 + 2*(i%5))
		switch i % 4 {
		case 0, 1:
			f = testFrame(yamuxTypeData, id, bytes.Repeat([]byte{byte(i)}, rand.Intn(3000)))
		case 2:
			f = testFrame(1, id, nil) // window update
		case 3:
			f = testFrame(2, 0, nil) // ping
			id = 0
		}
		in = append(in, tagged{id, f})
		all = append(all, f...)
	}
	var s frameSplitter
	var out []tagged
	for len(all) > 0 {
		n := min(len(all), 1+rand.Intn(5000))
		s.split(all[:n], func(id uint32, f []byte) { out = append(out, tagged{id, append([]byte(nil), f...)}) })
		all = all[n:]
	}
	if len(out) != len(in) {
		t.Fatalf("got %d frames, want %d", len(out), len(in))
	}
	for i := range in {
		if out[i].stream != in[i].stream || !bytes.Equal(out[i].frame, in[i].frame) {
			t.Fatalf("frame %d differs", i)
		}
	}
}

// Bytes that aren't yamux pass through unchanged and in order.
func TestFrameSplitterRaw(t *testing.T) {
	var s frameSplitter
	var got []byte
	for _, w := range []string{"hello", " raw ", "world"} {
		s.split([]byte(w), func(id uint32, f []byte) {
			if id != 0 {
				t.Errorf("raw bytes tagged with stream %d", id)
			}
			got = append(got, f...)
		})
	}
	if string(got) != "hello raw world" {
		t.Fatalf("got %q", got)
	}
}

// A frame queued behind a long download on another stream goes out in the
// very next chunk, each stream's frames stay in order, and chunks are full.
func TestFrameSchedulerInterleaves(t *testing.T) {
	const max = 128 << 10
	s := newFrameScheduler()
	var bulk [][]byte
	for i := 0; i < 64; i++ {
		f := testFrame(yamuxTypeData, 1, bytes.Repeat([]byte{byte(i)}, maxFrameSize-yamuxHeaderSize))
		bulk = append(bulk, f)
		s.push(1, f)
	}
	reply := testFrame(yamuxTypeData, 3, []byte("reply"))
	s.push(3, reply)
	ping := testFrame(2, 0, nil)
	s.push(0, ping)

	first := s.compose(max)
	if !bytes.HasPrefix(first, ping) {
		t.Error("session frame didn't open the chunk")
	}
	if !bytes.Contains(first, reply) {
		t.Fatal("frame behind the download didn't make the next chunk")
	}

	stream := first
	chunks := 1
	for s.bytes > 0 {
		c := s.compose(max)
		if s.bytes > 0 && len(c) != max {
			t.Fatalf("chunk %d: %d bytes, want a full %d", chunks, len(c), max)
		}
		stream = append(stream, c...)
		chunks++
	}
	var sp frameSplitter
	var got [][]byte
	sp.split(stream, func(id uint32, f []byte) {
		if id == 1 {
			got = append(got, append([]byte(nil), f...))
		}
	})
	if len(got) != len(bulk) {
		t.Fatalf("got %d download frames back, want %d", len(got), len(bulk))
	}
	for i := range bulk {
		if !bytes.Equal(got[i], bulk[i]) {
			t.Fatalf("download frame %d out of order or corrupt", i)
		}
	}
}

// Through a slow store, an echo on one stream stays quick while another
// stream downloads flat out: its reply doesn't queue behind the download.
func TestNoHeadOfLineBlocking(t *testing.T) {
	setPollTuning(t, 5*time.Millisecond, 20*time.Millisecond, 0, time.Hour)
	oPuts, oChunk := MaxConcurrentPuts, ChunkDataSize
	MaxConcurrentPuts, ChunkDataSize = 2, 32<<10
	t.Cleanup(func() { MaxConcurrentPuts, ChunkDataSize = oPuts, oChunk })

	c := &countingDAV{
		gets: make(map[string]int),
		h:    &webdav.Handler{FileSystem: webdav.NewMemFS(), LockSystem: webdav.NewMemLS()},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			time.Sleep(100 * time.Millisecond) // ~640 KB/s with 2 slots
		}
		c.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	dav := NewWebDAV(srv.URL, "u", "p", 10*time.Second, "")

	cp := NewPipe(dav, "hol", "c2s", "s2c", nil)
	if err := cp.Init(); err != nil {
		t.Fatal(err)
	}
	sp := NewPipe(dav, "hol", "s2c", "c2s", nil)
	cli, err := yamux.Client(NewPipeConn(cp), yamuxConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ys, err := yamux.Server(NewPipeConn(sp), yamuxConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cli.Close(); ys.Close() })
	// Runs first: cancel the pipes so closing doesn't upload the queued
	// download at this speed.
	t.Cleanup(func() { stopReaders(cp); stopReaders(sp) })

	// Server: the first byte of a stream picks bulk ('B') or echo ('E').
	go func() {
		for {
			s, err := ys.Accept()
			if err != nil {
				return
			}
			go func() {
				kind := make([]byte, 1)
				if _, err := io.ReadFull(s, kind); err != nil {
					return
				}
				if kind[0] == 'E' {
					io.Copy(s, s)
					return
				}
				buf := make([]byte, 64<<10)
				for {
					if _, err := s.Write(buf); err != nil {
						return
					}
				}
			}()
		}
	}()

	bulk, err := cli.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	bulk.Write([]byte{'B'})
	go io.Copy(io.Discard, bulk)
	time.Sleep(1500 * time.Millisecond) // let the download fill its window

	echo, err := cli.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	echo.Write([]byte{'E'})
	var worst time.Duration
	for i := 0; i < 3; i++ {
		start := time.Now()
		echo.SetDeadline(time.Now().Add(20 * time.Second))
		echo.Write([]byte("ping"))
		if _, err := io.ReadFull(echo, make([]byte, 4)); err != nil {
			t.Fatalf("echo %d: %v", i, err)
		}
		worst = max(worst, time.Since(start))
	}
	// A FIFO would queue the reply behind up to a window of the download:
	// over ten seconds at this speed.
	if worst > 2*time.Second {
		t.Fatalf("echo took up to %v during the download, want well under 2s", worst)
	}
	t.Logf("worst echo RTT during the download: %v", worst)
}
