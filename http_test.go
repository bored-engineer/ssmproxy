package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The client may finish sending before the proxy has established its tunnel.
func TestConnectEarlyHalfClose(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		io.WriteString(conn, "hello")
	}()
	conn := dialTCP(t, startProxy(t, &fakeSSM{delay: 50 * time.Millisecond}))
	io.WriteString(conn, "CONNECT "+l.Addr().String()+" HTTP/1.1\r\nHost: x\r\n\r\n")
	if err := conn.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT: %v, %v", resp, err)
	}
	if got, err := io.ReadAll(r); err != nil || string(got) != "hello" {
		t.Errorf("got %q, %v, want hello", got, err)
	}
}

func TestForwardedHopHeaders(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, name := range []string{"Forwarded", "X-Forwarded-Host"} {
			if v := r.Header.Get(name); v != "" {
				t.Errorf("received hop-by-hop %s: %q", name, v)
			}
		}
		if got := r.Header.Get("X-Forwarded-Proto"); got != "http" {
			t.Errorf("X-Forwarded-Proto = %q, want http", got)
		}
	}))
	defer origin.Close()
	client := proxyClient(t, nil, "http://"+startProxy(t, &fakeSSM{}))
	req, err := http.NewRequest("GET", origin.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Add("Connection", "keep-alive, forwarded")
	req.Header.Add("Connection", "X-FORWARDED-HOST")
	req.Header.Set("Forwarded", "for=192.0.2.1")
	req.Header.Set("X-Forwarded-Host", "example.org")
	req.Header.Set("X-Forwarded-Proto", "http")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("got %v", resp.Status)
	}
}

// Transport may continue a dial independently of the request that started it.
func TestHTTPDialShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	s := &server{log: slog.New(slog.DiscardHandler), dial: func(ctx context.Context, dst destination) (net.Conn, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	h := s.httpHandler(ctx)
	defer h.close()
	done := make(chan error, 1)
	go func() {
		_, err := h.transport.DialContext(t.Context(), "tcp", "db.internal:80")
		done <- err
	}()
	<-started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("dial outlived server shutdown")
	}
}

func TestRequestTrailers(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "hello" {
			t.Errorf("body = %q, %v", body, err)
		}
		for _, key := range []string{"X-Hop", "Proxy-Authorization"} {
			if _, ok := r.Trailer[key]; ok {
				t.Errorf("received hop-by-hop trailer %q", key)
			}
		}
		io.WriteString(w, strings.Join(r.Trailer.Values("X-Checksum"), ","))
	}))
	defer origin.Close()
	conn := dialTCP(t, startProxy(t, &fakeSSM{}))
	io.WriteString(conn, "POST "+origin.URL+"/ HTTP/1.1\r\nHost: x\r\n"+
		"Transfer-Encoding: chunked\r\nConnection: X-Hop\r\n"+
		"Trailer: X-Checksum, X-Hop, Proxy-Authorization\r\n\r\n"+
		"5\r\nhello\r\n0\r\nX-Checksum: abc\r\nX-Checksum: def\r\n"+
		"X-Hop: local\r\nProxy-Authorization: local\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "abc,def" {
		t.Fatalf("origin received trailer %q, %v, want abc,def", body, err)
	}
}

func TestUpgradeEarlyData(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n")
		io.CopyN(conn, rw, 5)
	}))
	defer origin.Close()
	conn := dialTCP(t, startProxy(t, &fakeSSM{}))
	io.WriteString(conn, "GET "+origin.URL+"/ HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\nhello")
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, nil)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade: %v, %v", resp, err)
	}
	body := make([]byte, 5)
	if _, err := io.ReadFull(r, body); err != nil || string(body) != "hello" {
		t.Fatalf("upgrade echo = %q, %v", body, err)
	}
}
