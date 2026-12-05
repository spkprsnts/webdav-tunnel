package tunnel

import (
	"io"
	"testing"
	"time"

	"github.com/libp2p/go-yamux/v5"
)

// A single stream must keep flowing past one full yamux window. go-yamux
// v5.1.0 loses credit when it grows a stream's window by RTT and stalls the
// stream for good after a few windows; see yamuxConfig.
func TestBulkStreamPastWindow(t *testing.T) {
	setPollTuning(t, 5*time.Millisecond, 20*time.Millisecond, 0, time.Hour)
	_, dav := newCountingDAV(t)
	cp := NewPipe(dav, "bulk", "c2s", "s2c", nil)
	if err := cp.Init(); err != nil {
		t.Fatal(err)
	}
	sp := NewPipe(dav, "bulk", "s2c", "c2s", nil)
	t.Cleanup(func() { stopReaders(cp); stopReaders(sp) })

	cli, err := yamux.Client(NewPipeConn(cp), yamuxConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := yamux.Server(NewPipeConn(sp), yamuxConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cli.Close(); srv.Close() })

	const total = muxWindowSize + 8<<20
	go func() {
		s, err := srv.Accept()
		if err != nil {
			return
		}
		buf := make([]byte, 64<<10)
		for sent := 0; sent < total; sent += len(buf) {
			if _, err := s.Write(buf); err != nil {
				return
			}
		}
	}()
	s, err := cli.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s.Write([]byte{0}) // deliver the SYN
	s.SetReadDeadline(time.Now().Add(20 * time.Second))
	n, err := io.CopyN(io.Discard, s, total)
	if err != nil {
		t.Fatalf("received %d of %d bytes (%.1f MB): %v", n, total, float64(n)/(1<<20), err)
	}
}
