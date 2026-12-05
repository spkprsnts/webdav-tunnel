package tunnel

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/libp2p/go-yamux/v5"
)

// A session the server never picks up is closed, and its backend cooled down
// so a pool moves on to another one.
func TestWatchServerPresenceGivesUp(t *testing.T) {
	old := serverPickupTimeout
	serverPickupTimeout = 200 * time.Millisecond
	t.Cleanup(func() { serverPickupTimeout = old })

	_, dav := newCountingDAV(t)
	backend := &Backend{Label: "b", Dav: dav}
	c1, c2 := net.Pipe()
	t.Cleanup(func() { c2.Close() })
	mux, err := yamux.Client(c1, yamuxConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		watchServerPresence(context.Background(), backend, "sess", mux)
		close(done)
	}()
	select {
	case <-mux.CloseChan():
	case <-time.After(3 * time.Second):
		t.Fatal("session not closed")
	}
	<-done
	if cooling, _ := backend.inCooldown(); !cooling {
		t.Error("backend not cooled down")
	}
}

// Once the server has written srv-hb, the session is left alone.
func TestWatchServerPresenceServerConnected(t *testing.T) {
	old := serverPickupTimeout
	serverPickupTimeout = 5 * time.Second
	t.Cleanup(func() { serverPickupTimeout = old })

	_, dav := newCountingDAV(t)
	ctx := context.Background()
	for _, p := range []string{"tunnel", "tunnel/sess"} {
		if err := dav.Mkcol(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := dav.Put(ctx, "tunnel/sess/srv-hb", []byte("1")); err != nil {
		t.Fatal(err)
	}
	backend := &Backend{Label: "b", Dav: dav}
	c1, c2 := net.Pipe()
	t.Cleanup(func() { c2.Close() })
	mux, err := yamux.Client(c1, yamuxConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mux.Close() })

	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		watchServerPresence(wctx, backend, "sess", mux)
		close(done)
	}()
	// First srv-hb check is one serverPollInterval in; give it a bit more.
	time.Sleep(serverPollInterval + 500*time.Millisecond)
	if mux.IsClosed() {
		t.Fatal("session closed although the server connected")
	}
	if cooling, _ := backend.inCooldown(); cooling {
		t.Error("backend cooled down although the server connected")
	}
	cancel()
	<-done
}
