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
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeForwarder dials directly instead of through SSM.
type fakeForwarder struct {
	dst    destination
	done   chan struct{}
	end    func()
	closed atomic.Bool
}

func (f *fakeForwarder) Dial(ctx context.Context) (net.Conn, error) {
	if f.Err() != nil {
		return nil, f.Err()
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", f.dst.String())
	if err != nil {
		return nil, err
	}
	return &noHalfClose{conn}, nil
}

func (f *fakeForwarder) Done() <-chan struct{} { return f.done }

func (f *fakeForwarder) Err() error {
	select {
	case <-f.done:
		return io.EOF
	default:
		return nil
	}
}

func (f *fakeForwarder) Close() error {
	f.end()
	f.closed.Store(true)
	return nil
}

// endedForwarder has ended, but did not close Done yet.
type endedForwarder struct{ *fakeForwarder }

func (f *endedForwarder) Dial(context.Context) (net.Conn, error) { return nil, io.EOF }
func (f *endedForwarder) Err() error                             { return io.EOF }

// noHalfClose hides CloseWrite, which SSM does not have.
type noHalfClose struct{ net.Conn }

type fakeSSM struct {
	mu       sync.Mutex
	sessions []*fakeForwarder
	err      error
	delay    time.Duration
}

func (s *fakeSSM) forward(ctx context.Context, dst destination) (forwarder, error) {
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	done := make(chan struct{})
	f := &fakeForwarder{dst: dst, done: done, end: sync.OnceFunc(func() { close(done) })}
	s.sessions = append(s.sessions, f)
	return f, nil
}

func (s *fakeSSM) started() []*fakeForwarder {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*fakeForwarder(nil), s.sessions...)
}

// startProxy returns the address of a proxy.
func startProxy(t *testing.T, ssm *fakeSSM) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	p := newPool(ssm.forward, time.Minute, log)
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan error, 1)
	go func() { finished <- (&server{dial: p.Dial, log: log}).Serve(ctx, l) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-finished:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve did not return")
		}
		p.Close()
		for _, f := range ssm.started() {
			if !f.closed.Load() {
				t.Errorf("session to %s was not closed", f.dst)
			}
		}
	})
	return l.Addr().String()
}

func proxyClient(t *testing.T, base *http.Client, proxy string) *http.Client {
	t.Helper()
	u, err := url.Parse(proxy)
	if err != nil {
		t.Fatal(err)
	}
	tr := &http.Transport{Proxy: http.ProxyURL(u)}
	if base != nil {
		tr.TLSClientConfig = base.Transport.(*http.Transport).TLSClientConfig
	}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr, Timeout: 10 * time.Second}
}

func dialTCP(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	return conn.(*net.TCPConn)
}

func TestProxy(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		for _, name := range []string{"Proxy-Connection", "Proxy-Authorization"} {
			if r.Header.Get(name) != "" {
				t.Errorf("%s was forwarded", name)
			}
		}
		io.WriteString(w, r.Host+" "+r.RequestURI+" "+r.Header.Get("X-Forwarded-For")+" "+string(body))
	})
	plain := httptest.NewServer(handler)
	defer plain.Close()
	secure := httptest.NewTLSServer(handler)
	defer secure.Close()

	for _, scheme := range []string{"http", "socks5", "socks5h"} {
		for _, origin := range []*httptest.Server{plain, secure} {
			t.Run(scheme+" to "+origin.URL[:5], func(t *testing.T) {
				ssm := &fakeSSM{}
				client := proxyClient(t, secure.Client(), scheme+"://"+startProxy(t, ssm))
				body := strings.Repeat("x", 1<<20)
				for range 3 {
					req, _ := http.NewRequest("POST", origin.URL+"/a%2Fb?q=1;2", strings.NewReader(body))
					req.Header.Set("Proxy-Connection", "keep-alive")
					req.Header.Set("X-Forwarded-For", "192.0.2.1")
					if scheme != "http" || origin == secure {
						req.Header.Del("Proxy-Connection") // not a proxy header end to end
					}
					resp, err := client.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					got, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					want := strings.SplitN(origin.URL, "://", 2)[1] + " /a%2Fb?q=1;2 192.0.2.1 " + body
					if err != nil || string(got) != want {
						t.Fatalf("got %.100q, %v, want %.100q", got, err, want)
					}
				}
				if n := len(ssm.started()); n != 1 {
					t.Errorf("%d sessions, want 1", n)
				}
			})
		}
	}
}

func TestStartFailure(t *testing.T) {
	ssm := &fakeSSM{err: errors.New("TargetNotConnected")}
	addr := startProxy(t, ssm)
	resp, err := proxyClient(t, nil, "http://"+addr).Get("http://db.internal/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusBadGateway || !strings.Contains(string(body), "TargetNotConnected") {
		t.Errorf("got %s %q", resp.Status, body)
	}
	if _, err := proxyClient(t, nil, "http://"+addr).Get("https://db.internal/"); err == nil || !strings.Contains(err.Error(), "Bad Gateway") {
		t.Errorf("CONNECT: %v", err)
	}
	if _, err := proxyClient(t, nil, "socks5://"+addr).Get("http://db.internal/"); err == nil || !strings.Contains(err.Error(), "general SOCKS server failure") {
		t.Errorf("SOCKS: %v", err)
	}
	// Failures are not remembered.
	origin := httptest.NewServer(http.NotFoundHandler())
	defer origin.Close()
	ssm.mu.Lock()
	ssm.err = nil
	ssm.mu.Unlock()
	resp, err = proxyClient(t, nil, "http://"+addr).Get(origin.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("got %s", resp.Status)
	}
}

func TestRejectedRequests(t *testing.T) {
	ssm := &fakeSSM{}
	addr := startProxy(t, ssm)
	for name, req := range map[string]string{
		"origin form":     "GET / HTTP/1.1\r\nHost: rebound.example\r\n\r\n",
		"https URL":       "GET https://db.internal/ HTTP/1.1\r\nHost: db.internal\r\n\r\n",
		"SSM parameter":   "CONNECT {{ssm:secret}}:443 HTTP/1.1\r\nHost: x\r\n\r\n",
		"CONNECT no port": "CONNECT db.internal HTTP/1.1\r\nHost: db.internal\r\n\r\n",
	} {
		conn := dialTCP(t, addr)
		io.WriteString(conn, req)
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil || resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: got %v, %v", name, resp, err)
		}
	}
	for name, tc := range map[string]struct{ req, want string }{
		"no acceptable method": {"\x05\x01\x02", "\x05\xff"},
		"BIND":                 {"\x05\x01\x00\x05\x02\x00\x01\x0a\x00\x00\x01\x00\x50", "\x05\x00\x05\x07"},
		"address type":         {"\x05\x01\x00\x05\x01\x00\x09", "\x05\x00\x05\x08"},
		"SSM parameter":        {"\x05\x01\x00\x05\x01\x00\x03\x07{{ssm:a\x00\x50", "\x05\x00\x05\x01"},
	} {
		conn := dialTCP(t, addr)
		io.WriteString(conn, tc.req)
		got := make([]byte, len(tc.want))
		if _, err := io.ReadFull(conn, got); err != nil || string(got) != tc.want {
			t.Errorf("%s: got %x, %v, want %x", name, got, err, tc.want)
		}
	}
	if n := len(ssm.started()); n != 0 {
		t.Errorf("%d sessions were started", n)
	}
}

// A client that is done sending still gets the response.
func TestHalfClose(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	hungUp := make(chan struct{})
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 5)
		io.ReadFull(conn, buf)
		time.Sleep(200 * time.Millisecond)
		conn.Write(buf)
		conn.Read(buf) // returns once the proxy closes the connection
		close(hungUp)
	}()
	conn := dialTCP(t, startProxy(t, &fakeSSM{}))
	// Data sent before the response to CONNECT must not be lost either.
	io.WriteString(conn, "CONNECT "+l.Addr().String()+" HTTP/1.1\r\nHost: x\r\n\r\nhello")
	want := "HTTP/1.1 200 Connection established\r\n\r\n"
	reply := make([]byte, len(want))
	if _, err := io.ReadFull(conn, reply); err != nil || string(reply) != want {
		t.Fatalf("got %q, %v", reply, err)
	}
	conn.CloseWrite()
	if got, err := io.ReadAll(conn); err != nil || string(got) != "hello" {
		t.Errorf("got %q, %v", got, err)
	}
	select {
	case <-hungUp:
	case <-time.After(5 * time.Second):
		t.Error("the destination was not closed")
	}
}

func echoListener(t *testing.T) destination {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() { defer conn.Close(); io.Copy(conn, conn) }()
		}
	}()
	return destination{"", l.Addr().(*net.TCPAddr).Port}
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !f(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestPool(t *testing.T) {
	dst := echoListener(t)
	log := slog.New(slog.DiscardHandler)

	t.Run("concurrent dials share a session", func(t *testing.T) {
		ssm := &fakeSSM{delay: 50 * time.Millisecond}
		p := newPool(ssm.forward, 0, log)
		defer p.Close()
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				conn, err := p.Dial(t.Context(), dst)
				if err != nil {
					t.Error(err)
					return
				}
				conn.Close()
			})
		}
		wg.Wait()
		if n := len(ssm.started()); n != 1 {
			t.Errorf("%d sessions, want 1", n)
		}
	})

	t.Run("idle sessions are closed", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 50*time.Millisecond, log)
		defer p.Close()
		conn, err := p.Dial(t.Context(), dst)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(150 * time.Millisecond)
		if ssm.started()[0].closed.Load() {
			t.Fatal("closed while in use")
		}
		conn.Close()
		conn.Close() // must not be counted twice
		eventually(t, "the session to close", ssm.started()[0].closed.Load)
		if conn, err = p.Dial(t.Context(), dst); err != nil {
			t.Fatal(err)
		}
		conn.Close()
		if n := len(ssm.started()); n != 2 {
			t.Errorf("%d sessions, want 2", n)
		}
	})

	t.Run("ended sessions are replaced", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 0, log)
		defer p.Close()
		for range 20 {
			conn, err := p.Dial(t.Context(), dst)
			if err != nil {
				t.Fatal(err)
			}
			conn.Close()
			started := ssm.started()
			started[len(started)-1].end()
		}
	})

	t.Run("a cancelled dial does not cancel others", func(t *testing.T) {
		ssm := &fakeSSM{delay: 100 * time.Millisecond}
		p := newPool(ssm.forward, 0, log)
		defer p.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if _, err := p.Dial(ctx, dst); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v", err)
		}
		conn, err := p.Dial(t.Context(), dst)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		if n := len(ssm.started()); n != 1 {
			t.Errorf("%d sessions, want 1", n)
		}
	})

	t.Run("close while starting", func(t *testing.T) {
		p := newPool((&fakeSSM{delay: time.Hour}).forward, 0, log)
		errc := make(chan error, 1)
		go func() { _, err := p.Dial(t.Context(), dst); errc <- err }()
		eventually(t, "the session to start", func() bool { p.mu.Lock(); defer p.mu.Unlock(); return len(p.tunnels) == 1 })
		p.Close()
		if err := <-errc; err == nil {
			t.Error("Dial succeeded")
		}
		if _, err := p.Dial(t.Context(), dst); !errors.Is(err, net.ErrClosed) {
			t.Errorf("got %v after Close", err)
		}
	})
}

func TestPoolMultipleSessions(t *testing.T) {
	dst := echoListener(t)
	log := slog.New(slog.DiscardHandler)
	dial := func(t *testing.T, p *pool) net.Conn {
		t.Helper()
		conn, err := p.Dial(t.Context(), dst)
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}
	// active returns the number of connections of each session, oldest first.
	active := func(p *pool) (n []int) {
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, t := range p.tunnels[dst] {
			n = append(n, t.active)
		}
		return n
	}
	expect := func(t *testing.T, p *pool, want ...int) {
		t.Helper()
		if got := active(p); !slices.Equal(got, want) {
			t.Fatalf("connections per session are %v, want %v", got, want)
		}
	}

	t.Run("connections are spread", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 0, log)
		p.max = 3
		defer p.Close()
		var conns []net.Conn
		for range 7 {
			conns = append(conns, dial(t, p))
		}
		expect(t, p, 3, 2, 2)
		conns[1].Close()
		conns[4].Close()
		expect(t, p, 3, 0, 2)
		dial(t, p)
		expect(t, p, 3, 1, 2)
	})

	t.Run("a burst waits for its own sessions", func(t *testing.T) {
		var starting atomic.Int32
		ssm := &fakeSSM{delay: 20 * time.Millisecond}
		p := newPool(func(ctx context.Context, dst destination) (forwarder, error) {
			if starting.Add(1) > 1 {
				t.Error("sessions were started simultaneously")
			}
			defer starting.Add(-1)
			return ssm.forward(ctx, dst)
		}, 0, log)
		p.max = 4
		defer p.Close()
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				if _, err := p.Dial(t.Context(), dst); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		expect(t, p, 2, 2, 2, 2)
	})

	t.Run("sequential connections use one session", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 0, log)
		p.max = 4
		defer p.Close()
		for range 5 {
			dial(t, p).Close()
		}
		expect(t, p, 0)
	})

	t.Run("unneeded sessions are closed", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 50*time.Millisecond, log)
		p.max = 2
		defer p.Close()
		dial(t, p)
		dial(t, p).Close()
		started := ssm.started()
		eventually(t, "the second session to close", started[1].closed.Load)
		if started[0].closed.Load() {
			t.Error("closed while in use")
		}
		expect(t, p, 1)
	})

	t.Run("a failure to start falls back to another session", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 0, log)
		p.max = 3
		defer p.Close()
		dial(t, p)
		ssm.mu.Lock()
		ssm.err = errors.New("ThrottlingException")
		ssm.mu.Unlock()
		dial(t, p)
		expect(t, p, 2)
		// It is attempted again for the next connection.
		ssm.mu.Lock()
		ssm.err = nil
		ssm.mu.Unlock()
		dial(t, p)
		expect(t, p, 2, 1)
	})

	t.Run("a slow start falls back to another session", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 0, log)
		p.max = 2
		p.share = 20 * time.Millisecond
		defer p.Close()
		dial(t, p)
		ssm.delay = time.Hour // no session is being started
		dial(t, p)
		expect(t, p, 2, 0)
	})

	t.Run("a slow start is awaited without other sessions", func(t *testing.T) {
		p := newPool((&fakeSSM{delay: 100 * time.Millisecond}).forward, 0, log)
		p.max = 2
		p.share = time.Millisecond
		defer p.Close()
		dial(t, p)
		expect(t, p, 1)
	})

	t.Run("a failure after a retry falls back to another session", func(t *testing.T) {
		// The session to replace has ended, which the pool has yet to notice.
		stale := &fakeForwarder{dst: dst, done: make(chan struct{}), end: func() {}}
		ended := &endedForwarder{stale}
		var starts atomic.Int32
		ssm := &fakeSSM{}
		p := newPool(func(ctx context.Context, dst destination) (forwarder, error) {
			switch starts.Add(1) {
			case 1:
				return ssm.forward(ctx, dst)
			case 2:
				return ended, nil
			}
			return nil, errors.New("ThrottlingException")
		}, 0, log)
		p.max = 2
		defer p.Close()
		dial(t, p)
		dial(t, p)
		expect(t, p, 2)
		if n := starts.Load(); n != 3 {
			t.Errorf("%d starts, want 3", n)
		}
	})

	t.Run("abandoned sessions are not started", func(t *testing.T) {
		release := make(chan struct{})
		var mu sync.Mutex
		var started []destination
		ssm := &fakeSSM{}
		p := newPool(func(ctx context.Context, to destination) (forwarder, error) {
			mu.Lock()
			started = append(started, to)
			mu.Unlock()
			<-release
			return ssm.forward(ctx, dst)
		}, 0, log)
		defer p.Close()
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := p.Dial(t.Context(), dst); err != nil {
				t.Error(err)
			}
		})
		count := func() int { mu.Lock(); defer mu.Unlock(); return len(started) }
		eventually(t, "the first session to start", func() bool { return count() == 1 })
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if _, err := p.Dial(ctx, destination{"abandoned", 1}); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v", err)
		}
		close(release)
		wg.Wait()
		eventually(t, "the abandoned session to be removed", func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			return len(p.tunnels) == 1
		})
		if n := count(); n != 1 {
			t.Errorf("%d sessions were started, want 1", n)
		}
	})

	t.Run("a failure without other sessions is reported", func(t *testing.T) {
		want := errors.New("TargetNotConnected")
		p := newPool((&fakeSSM{err: want}).forward, 0, log)
		p.max = 3
		defer p.Close()
		if _, err := p.Dial(t.Context(), dst); !errors.Is(err, want) {
			t.Errorf("got %v, want %v", err, want)
		}
	})

	t.Run("an ended session does not affect others", func(t *testing.T) {
		ssm := &fakeSSM{}
		p := newPool(ssm.forward, 0, log)
		p.max = 2
		defer p.Close()
		dial(t, p)
		dial(t, p)
		ssm.started()[0].end()
		eventually(t, "the ended session to be removed", func() bool { return len(active(p)) == 1 })
		dial(t, p)
		expect(t, p, 1, 1)
		if n := len(ssm.started()); n != 3 {
			t.Errorf("%d sessions, want 3", n)
		}
	})
}

func TestParseDestination(t *testing.T) {
	for _, tc := range []struct{ host, port, want string }{
		{"DB.internal", "5432", "db.internal:5432"},
		{"10.0.0.1", "80", "10.0.0.1:80"},
		{"::ffff:10.0.0.1", "80", "10.0.0.1:80"},
		{"fd00::1", "80", "[fd00::1]:80"},
		{"127.0.0.1", "80", "localhost:80"},
		{"::1", "80", "localhost:80"},
		{"localhost", "80", "localhost:80"},
		{"", "80", ""},
		{"a b", "80", ""},
		{"-a", "80", ""},
		{"{{ssm:a}}", "80", ""},
		{"fe80::1%eth0", "80", ""},
		{"a", "0", ""},
		{"a", "65536", ""},
		{"a", "http", ""},
	} {
		dst, err := parseDestination(tc.host, tc.port)
		if got := dst.String(); (err == nil) != (tc.want != "") || err == nil && got != tc.want {
			t.Errorf("%q %q: got %s, %v, want %q", tc.host, tc.port, got, err, tc.want)
		}
	}
}
