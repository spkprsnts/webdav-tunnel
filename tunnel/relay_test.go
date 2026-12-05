package tunnel

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

// socksConnect opens a no-auth SOCKS5 CONNECT to target through socksAddr.
func socksConnect(t *testing.T, socksAddr string, target *net.TCPAddr) *net.TCPConn {
	t.Helper()
	c, err := net.Dial("tcp", socksAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(5 * time.Second))
	c.Write([]byte{0x05, 0x01, 0x00})
	var sel [2]byte
	if _, err := io.ReadFull(c, sel[:]); err != nil || sel[1] != 0x00 {
		t.Fatalf("method selection: %v %v", sel, err)
	}
	req := []byte{0x05, 0x01, 0x00, 0x01}
	req = append(req, target.IP.To4()...)
	req = binary.BigEndian.AppendUint16(req, uint16(target.Port))
	c.Write(req)
	var rep [10]byte
	if _, err := io.ReadFull(c, rep[:]); err != nil || rep[1] != 0x00 {
		t.Fatalf("CONNECT reply: %v %v", rep, err)
	}
	c.SetDeadline(time.Time{})
	return c.(*net.TCPConn)
}

// startTarget serves each connection on a local TCP listener with handle.
func startTarget(t *testing.T, handle func(net.Conn)) *net.TCPAddr {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				handle(c)
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr)
}

// A client that half-closes after its request still gets the reply.
func TestRelayHalfClose(t *testing.T) {
	target := startTarget(t, func(c net.Conn) {
		req, _ := io.ReadAll(c) // until the client's FIN
		c.Write(append([]byte("reply to "), req...))
	})
	c := socksConnect(t, startMuxedSocks(t, nil), target)
	c.Write([]byte("request"))
	c.CloseWrite()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "reply to request" {
		t.Fatalf("got %q, %v; want the reply after a half-close", got, err)
	}
}

// When the client goes away mid-download, the target connection is torn down
// promptly — whether the client's close arrives as a RST or as a FIN.
func TestRelayClientGoneStopsTarget(t *testing.T) {
	for _, mode := range []string{"rst", "fin"} {
		t.Run(mode, func(t *testing.T) {
			stopped := make(chan struct{})
			target := startTarget(t, func(c net.Conn) {
				defer close(stopped)
				buf := make([]byte, 32<<10)
				for {
					if _, err := c.Write(buf); err != nil {
						return
					}
				}
			})
			c := socksConnect(t, startMuxedSocks(t, nil), target)
			if _, err := io.ReadFull(c, make([]byte, 64<<10)); err != nil {
				t.Fatal(err)
			}
			if mode == "rst" {
				c.SetLinger(0)
			}
			c.Close()
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("target kept sending after the client went away")
			}
		})
	}
}
