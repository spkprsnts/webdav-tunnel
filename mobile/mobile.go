// Package mobile exposes the WebDAV tunnel client as a gomobile library.
//
// Build an Android AAR:
//
//	go install golang.org/x/mobile/cmd/gomobile@latest
//	gomobile init
//	gomobile bind -target android -o webdav-tunnel.aar webdav-tunnel/mobile
package mobile

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"webdav-tunnel/tunnel"
)

var (
	running   atomic.Bool
	cancelFn  context.CancelFunc
	encKey    []byte
	dnsServer string
)

// Start starts the WebDAV SOCKS5 tunnel client.
//
// webdavURL, login, password: WebDAV server credentials.
// socksListen: local address for the SOCKS5 proxy, e.g. "127.0.0.1:1080".
// socksUser, socksPass: optional SOCKS5 authentication (pass empty strings to disable).
//
// The call verifies WebDAV connectivity before returning. Returns an error on
// failure; the tunnel must be stopped with Stop() before calling Start() again.
func Start(webdavURL, login, password, socksListen, socksUser, socksPass string) error {
	if running.Swap(true) {
		return errors.New("tunnel already running")
	}

	dav := tunnel.NewWebDAV(webdavURL, login, password, 60*time.Second, dnsServer)

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer pingCancel()
	if err := dav.Ping(pingCtx); err != nil {
		running.Store(false)
		return fmt.Errorf("WebDAV connection failed: %w", err)
	}

	pool := tunnel.NewBackendPool([]*tunnel.Backend{{Label: webdavURL, Dav: dav, EncKey: encKey}})

	ctx, cancel := context.WithCancel(context.Background())
	cancelFn = cancel

	go func() {
		defer running.Store(false)
		if err := tunnel.RunProxy(ctx, pool, socksListen, socksUser, socksPass, ""); err != nil {
			log.Printf("tunnel proxy error: %v", err)
		}
	}()

	return nil
}

// Stop stops the tunnel. Safe to call multiple times.
func Stop() {
	if cancelFn != nil {
		cancelFn()
		cancelFn = nil
	}
	running.Store(false)
}

// IsRunning reports whether the tunnel proxy is active.
func IsRunning() bool {
	return running.Load()
}

// ── tuning ────────────────────────────────────────────────────────────────────
// Call these before Start() to override the defaults.

// SetPollMaxMs sets the maximum poll interval in milliseconds (default 500).
func SetPollMaxMs(ms int) { tunnel.PollInterval = time.Duration(ms) * time.Millisecond }

// SetPollIdleMs sets the maximum poll interval in milliseconds once the
// tunnel has carried no traffic for 10 s (default 2000). It trades a little
// latency on the first request after a pause for far fewer requests to the
// WebDAV storage while idle; 0 disables it.
func SetPollIdleMs(ms int) { tunnel.PollIdleInterval = time.Duration(ms) * time.Millisecond }

// SetPollMinMs sets the starting poll interval in milliseconds (default 200).
func SetPollMinMs(ms int) { tunnel.MinPollInterval = time.Duration(ms) * time.Millisecond }

// SetCoalesceMs sets the write coalescing window in milliseconds (default 10).
func SetCoalesceMs(ms int) { tunnel.CoalesceDelay = time.Duration(ms) * time.Millisecond }

// SetChunkSize sets the chunk size in bytes (default 131071).
func SetChunkSize(n int) { tunnel.ChunkDataSize = n }

// SetConcurrentPuts sets the parallel upload limit (default 16).
func SetConcurrentPuts(n int) { tunnel.MaxConcurrentPuts = n }

// SetReadAheadMin sets the minimum concurrent prefetch GETs (default 3).
func SetReadAheadMin(n int) { tunnel.MinReadAheadWindow = n }

// SetReadAheadMax sets the maximum concurrent prefetch GETs (default 16).
func SetReadAheadMax(n int) { tunnel.MaxReadAheadWindow = n }

// SetEncrypt enables AES-256-GCM encryption of tunnel data.
// The key is derived from the WebDAV login and password (via scrypt), so
// both client and server must use the same login+password. Call before
// Start(), with the same login/password values passed to it.
func SetEncrypt(login, password string) error {
	key, err := tunnel.DeriveKey(login, password)
	if err != nil {
		return err
	}
	encKey = key
	return nil
}

// ClearEncrypt disables encryption (default). Call before Start().
func ClearEncrypt() { encKey = nil }

// SetDNSServer overrides the DNS server used to resolve the WebDAV backend's
// hostname, e.g. "1.1.1.1:53" — useful when the device's default DNS is
// blocked or filtered. Only affects reaching the backend itself; it has no
// effect on how SOCKS5-tunneled traffic's destinations are resolved (that
// always happens server-side). Call before Start().
func SetDNSServer(addr string) { dnsServer = addr }

// ClearDNSServer reverts to the OS resolver (default). Call before Start().
func ClearDNSServer() { dnsServer = "" }

// SetTLSFingerprint selects the TLS ClientHello sent to HTTPS WebDAV
// backends: "chrome" (default, mimics Chrome to match the User-Agent) or
// "go" (standard library; an escape hatch for servers that reject the
// Chrome handshake). Call before Start().
func SetTLSFingerprint(fp string) error {
	if fp != "chrome" && fp != "go" {
		return fmt.Errorf("unknown TLS fingerprint %q (want chrome or go)", fp)
	}
	tunnel.TLSFingerprint = fp
	return nil
}

// SetUserAgent replaces the Chrome User-Agent on WebDAV requests, for
// providers that throttle or block clients by User-Agent. The Chrome-only
// headers are dropped with it; pair a non-browser value with
// SetTLSFingerprint("go"). Call before Start().
func SetUserAgent(ua string) error {
	if err := tunnel.CheckUserAgent(ua); err != nil {
		return err
	}
	tunnel.UserAgent = ua
	return nil
}

// ClearUserAgent reverts to the Chrome User-Agent (default). Call before Start().
func ClearUserAgent() { tunnel.UserAgent = "" }
