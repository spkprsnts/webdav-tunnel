package tunnel

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"net"
	"sync"
	"time"

	"github.com/libp2p/go-yamux/v5"
)

const initFailCooldown = 10 * time.Second

// serverPickupTimeout is how long the client waits for the server to pick up
// a new session (write srv-hb) before it gives up on it, cools the backend
// down and reconnects. A var for tests.
var serverPickupTimeout = 45 * time.Second

// serverPollInterval is how often the server lists each backend's sessions.
const serverPollInterval = 3 * time.Second

// RunProxy starts the SOCKS5 proxy client. Blocks until ctx is cancelled.
// Returns an error if the listener cannot be started. If healthListen is
// non-empty, an HTTP health endpoint is served there (see HealthStats).
func RunProxy(ctx context.Context, pool *BackendPool, listenAddr, socksUser, socksPass, healthListen string) error {
	for _, b := range pool.All() {
		ensureTunnelDir(b.Dav)
	}

	health := NewHealthStats()
	if healthListen != "" {
		go health.Serve(healthListen, pool)
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		ln.Close()
	}()
	log.Printf("SOCKS5 proxy listening on %s", listenAddr)

	// Buffer incoming connections while the mux reconnects.
	connCh := make(chan net.Conn, 128)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return // closed by ctx or network error
			}
			connCh <- conn
		}
	}()

	for {
		if ctx.Err() != nil {
			return nil
		}
		sid := newSessionID()
		backend := pool.Pick()
		pipe := NewPipe(backend.Dav, sid, "c2s", "s2c", backend.EncKey)
		if err := pipe.Init(); err != nil {
			log.Printf("[%s] pipe init failed on backend %s: %v", sid, backend.Label, err)
			var rlErr *rateLimitError
			if errors.As(err, &rlErr) {
				backend.Cooldown(rlErr.wait)
			} else {
				backend.Cooldown(initFailCooldown)
			}
			select {
			case <-time.After(3 * time.Second):
			case <-ctx.Done():
				return nil
			}
			continue
		}

		hbDone := make(chan struct{})
		pipe.StartHeartbeat(hbDone)
		pipe.WatchDone()

		muxSess, err := yamux.Client(NewPipeConn(pipe), yamuxConfig(), nil)
		if err != nil {
			log.Printf("[%s] yamux error: %v", sid, err)
			close(hbDone)
			pipe.Cleanup()
			select {
			case <-time.After(3 * time.Second):
			case <-ctx.Done():
				return nil
			}
			continue
		}
		log.Printf("[%s] mux ready, waiting for server...", sid)
		go watchServerPresence(ctx, backend, sid, muxSess)

		health.SessionStarted(sid, backend.Label)
		proxyMuxLoop(ctx, muxSess, connCh, socksUser, socksPass)
		health.SessionEnded(sid)

		muxSess.Close()
		close(hbDone)
		pipe.Cleanup()

		if ctx.Err() != nil {
			return nil
		}
		log.Printf("[%s] mux closed, reconnecting...", sid)
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return nil
		}
	}
}

// RunServer polls for client sessions across every backend in the pool and
// handles them. Blocks indefinitely. If healthListen is non-empty, an HTTP
// health endpoint is served there (see HealthStats).
func RunServer(pool *BackendPool, proxy *ProxyConfig, healthListen string) {
	for _, b := range pool.All() {
		ensureTunnelDir(b.Dav)
	}
	log.Printf("server mode: dynamic target (SOCKS5 passthrough)")
	if proxy != nil {
		log.Printf("server mode: routing through SOCKS5 proxy %s", proxy.addr)
	}
	for _, b := range pool.All() {
		go startupCleanup(b.Dav)
	}

	health := NewHealthStats()
	if healthListen != "" {
		go health.Serve(healthListen, pool)
	}

	type sessionEntry struct {
		closedAt time.Time
	}
	known := make(map[string]*sessionEntry)
	var mu sync.Mutex

	// Periodically remove closed sessions (kept for 5 min to avoid re-processing
	// a session while WebDAV file deletion is still in flight).
	go func() {
		for {
			time.Sleep(5 * time.Minute)
			mu.Lock()
			for id, e := range known {
				if !e.closedAt.IsZero() && time.Since(e.closedAt) > 5*time.Minute {
					delete(known, id)
				}
			}
			mu.Unlock()
		}
	}()

	// Each backend is polled on its own, so a slow or hanging one (up to the
	// HTTP timeout per request) doesn't hold up picking up sessions elsewhere.
	poll := func(backend *Backend) {
		for {
			if cooling, until := backend.inCooldown(); cooling {
				time.Sleep(time.Until(until))
				continue
			}
			sessions, err := backend.Dav.ListSessions(context.Background(), func(sid string) bool {
				mu.Lock()
				defer mu.Unlock()
				_, seen := known[backend.Label+"|"+sid]
				return seen
			})
			if err != nil {
				log.Printf("backend %s: list sessions error: %v", backend.Label, err)
				var rlErr *rateLimitError
				if errors.As(err, &rlErr) {
					backend.Cooldown(rlErr.wait)
				} else {
					backend.Cooldown(initFailCooldown)
				}
				continue
			}
			for _, sid := range sessions {
				key := backend.Label + "|" + sid
				mu.Lock()
				_, seen := known[key]
				if !seen {
					known[key] = &sessionEntry{}
				}
				mu.Unlock()
				if seen {
					continue
				}
				health.SessionStarted(key, backend.Label)
				go func() {
					serverMuxSession(backend.Dav, sid, proxy, backend.EncKey)
					health.SessionEnded(key)
					mu.Lock()
					if e, ok := known[key]; ok {
						e.closedAt = time.Now()
					}
					mu.Unlock()
				}()
			}
			time.Sleep(serverPollInterval)
		}
	}
	for _, b := range pool.All() {
		go poll(b)
	}
	select {}
}

func watchServerPresence(ctx context.Context, backend *Backend, sid string, mux *yamux.Session) {
	hbPath := "tunnel/" + sid + "/srv-hb"
	muxClosed := mux.CloseChan()

	// Phase 1: wait for the server to write srv-hb.
	deadline := time.NewTimer(serverPickupTimeout)
	defer deadline.Stop()
	tick := time.NewTicker(serverPollInterval)
	defer tick.Stop()
waitLoop:
	for {
		select {
		case <-muxClosed:
			return
		case <-ctx.Done():
			return
		case <-deadline.C:
			log.Printf("[%s] server has not picked up the session on backend %s within %v — is the server running? Reconnecting",
				sid, backend.Label, serverPickupTimeout)
			backend.Cooldown(0)
			mux.Close()
			return
		case <-tick.C:
			_, status, _ := backend.Dav.Get(ctx, hbPath)
			if status == 200 {
				log.Printf("[%s] server connected", sid)
				break waitLoop
			}
		}
	}

	// Phase 2: mux closing after a successful connection means server went away.
	select {
	case <-muxClosed:
		if ctx.Err() == nil {
			log.Printf("[%s] server connection lost", sid)
		}
	case <-ctx.Done():
	}
}

func startupCleanup(dav *WebDAV) {
	ctx := context.Background()
	hrefs, err := dav.Propfind(ctx, "tunnel", "1")
	if err != nil || len(hrefs) == 0 {
		return
	}
	var sids []string
	for _, href := range hrefs {
		sid := lastPathSegment(href)
		if sid == "" || sid == "tunnel" {
			continue
		}
		sids = append(sids, sid)
	}
	if len(sids) == 0 {
		return
	}
	log.Printf("startup: terminating %d stale sessions", len(sids))
	var wg sync.WaitGroup
	for _, sid := range sids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			NewPipe(dav, id, "s2c", "c2s", nil).SignalDone()
			dav.Delete(ctx, "tunnel/"+id+"/init")
		}(sid)
	}
	wg.Wait()
	time.Sleep(time.Second)
	for _, sid := range sids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			dav.Delete(ctx, "tunnel/"+id)
		}(sid)
	}
	wg.Wait()
	log.Printf("startup: cleanup complete")
}

func ensureTunnelDir(dav *WebDAV) {
	ctx := context.Background()
	if err := dav.EnsureBasePath(ctx); err != nil {
		log.Printf("warning: base URL path does not exist and could not be created: %v", err)
	}
	if err := dav.Mkcol(ctx, "tunnel"); err != nil {
		log.Printf("warning: mkcol tunnel dir: %v", err)
	}
}

func newSessionID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}
