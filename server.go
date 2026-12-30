package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"syscall"
	"time"

	"github.com/bored-engineer/ssmsession"
)

const (
	// handshakeTimeout bounds how long clients may take to send their request.
	handshakeTimeout = 30 * time.Second
	// dialTimeout bounds establishing a connection, including its session.
	dialTimeout = 60 * time.Second
	// lingerTimeout is how long a destination may stay silent after the client
	// stopped sending, see relay.
	lingerTimeout = 2 * time.Second
)

// server is an HTTP and SOCKS5 proxy. Both are served by the same listener, and
// told apart by the first byte sent by the client.
type server struct {
	dial func(context.Context, destination) (net.Conn, error)
	idle time.Duration
	log  *slog.Logger
}

// Serve accepts connections from l, which it closes, until ctx is done. It
// returns after all connections are closed.
func (s *server) Serve(ctx context.Context, l net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)

	handler := s.httpHandler(ctx)
	defer handler.close()
	web := &connListener{ctx: ctx, addr: l.Addr(), conns: make(chan net.Conn)}
	srv := &http.Server{
		Handler:           handler,
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ConnContext:       func(ctx context.Context, c net.Conn) context.Context { return context.WithValue(ctx, clientKey{}, c) },
		ReadHeaderTimeout: handshakeTimeout,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelDebug),
	}
	defer srv.Close()

	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { _ = srv.Serve(web) })
	return s.accept(ctx, l, func(ctx context.Context, conn net.Conn) { s.serveConn(ctx, conn, web) })
}

// accept calls handle for each connection from l, which it closes, until ctx is
// done. It returns after all calls have, whose context is done by then.
func (s *server) accept(ctx context.Context, l net.Listener, handle func(context.Context, net.Conn)) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	context.AfterFunc(ctx, func() { _ = l.Close() })
	var delay time.Duration
	for {
		conn, err := l.Accept()
		if ctx.Err() != nil {
			if err == nil {
				_ = conn.Close()
			}
			return nil
		}
		if retryAccept(err) {
			delay = min(max(2*delay, 5*time.Millisecond), time.Second)
			s.log.Warn("accepting connection", "error", err, "retry_in", delay)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
			}
			continue
		} else if err != nil {
			return err
		}
		delay = 0
		wg.Go(func() { handle(ctx, conn) })
	}
}

// Accept wraps permanent failures in net.OpError too. Back off only for
// transient errors and resource pressure, so a failed listener stops its peers.
func retryAccept(err error) bool {
	if err == nil || errors.Is(err, net.ErrClosed) {
		return false
	}
	var ne net.Error
	//lint:ignore SA1019 net/http also uses Temporary to decide whether to retry Accept
	return errors.As(err, &ne) && ne.Temporary() ||
		errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.ENOBUFS) || errors.Is(err, syscall.ENOMEM)
}

func (s *server) serveConn(ctx context.Context, conn net.Conn, web *connListener) {
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	r := bufio.NewReader(conn)
	client := &bufferedConn{Conn: conn, r: r}
	_ = conn.SetDeadline(time.Now().Add(handshakeTimeout))
	first, err := r.Peek(1)
	if err != nil {
		_ = conn.Close()
		return
	}
	if first[0] == socksVersion {
		s.serveSOCKS(ctx, client)
		return
	}
	_ = conn.SetDeadline(time.Time{})
	select {
	case web.conns <- client:
	case <-ctx.Done():
		_ = conn.Close()
	}
}

// connect dials dst for a client.
func (s *server) connect(ctx context.Context, dst destination) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	conn, err := s.dial(ctx, dst)
	if err != nil {
		s.log.Error("connecting", "destination", dst.String(), "error", err)
		return nil, err
	}
	s.log.Debug("connected", "destination", dst.String())
	return conn, nil
}

// tunnel relays between client and remote and logs the outcome.
func (s *server) tunnel(ctx context.Context, dst destination, client, remote net.Conn) {
	err := relay(ctx, client, remote)
	switch {
	case errors.Is(err, ssmsession.ErrConnectionRefused):
		// The client was already told that the connection succeeded, so this
		// is the only place that explains why it was closed.
		s.log.Error("the instance could not connect", "destination", dst.String())
	case err != nil:
		s.log.Debug("disconnected", "destination", dst.String(), "error", err)
	default:
		s.log.Debug("disconnected", "destination", dst.String())
	}
}

// relay copies in both directions until the connection is over, and closes both
// sides.
//
// SSM has no half-close: closing the remote side also discards what it has yet to
// send. A client that stops sending may either be gone or be waiting for the
// rest of a response, so the remote side is kept until it is silent.
func relay(ctx context.Context, client, remote net.Conn) error {
	closeRemote := sync.OnceFunc(func() { _ = remote.Close() })
	closeBoth := func() {
		_ = client.Close()
		closeRemote()
	}
	stop := context.AfterFunc(ctx, closeBoth)
	defer stop()

	src := &lingerReader{conn: remote, close: closeRemote}
	sent := make(chan struct{})
	var writeErr error
	go func() {
		defer close(sent)
		var clientErr error
		// Hide ReadFrom and WriteTo, which would bypass the wrappers.
		_, err := io.Copy(struct{ io.Writer }{remote}, errReader{r: client, err: &clientErr})
		if clientErr != nil {
			closeBoth()
			return
		}
		writeErr = err
		src.linger()
	}()
	_, err := io.Copy(struct{ io.Writer }{client}, src)
	if cw, ok := client.(interface{ CloseWrite() error }); ok && err == nil {
		_ = cw.CloseWrite()
	}
	closeBoth()
	<-sent
	if ctx.Err() != nil {
		return nil
	}
	// A failed upload can be followed by a clean EOF. Preserve the more
	// specific connection refusal if either direction reported it.
	if err == nil || errors.Is(writeErr, ssmsession.ErrConnectionRefused) {
		return writeErr
	}
	return err
}

// errReader records the first non-EOF read error from r.
type errReader struct {
	r   io.Reader
	err *error
}

func (r errReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && err != io.EOF && *r.err == nil {
		*r.err = err
	}
	return n, err
}

// lingerReader reads from conn. After linger is called, it reports EOF once no
// data has arrived for lingerTimeout.
type lingerReader struct {
	conn  net.Conn
	close func()

	mu      sync.Mutex
	on      bool
	reading bool
	timer   *time.Timer
}

// Only time pending reads. A slow write to the client doesn't count as
// silence from the destination. Close unblocks even connections that don't
// implement read deadlines.
func (r *lingerReader) armLocked() {
	if r.timer == nil {
		r.timer = time.AfterFunc(lingerTimeout, r.close)
	} else {
		r.timer.Reset(lingerTimeout)
	}
}

func (r *lingerReader) linger() {
	r.mu.Lock()
	r.on = true
	if r.reading {
		r.armLocked()
	}
	r.mu.Unlock()
}

func (r *lingerReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	r.reading = true
	if r.on {
		r.armLocked()
	}
	r.mu.Unlock()
	n, err := r.conn.Read(p)
	r.mu.Lock()
	r.reading = false
	if r.timer != nil && !r.timer.Stop() {
		err = io.EOF // timer fired and closed the connection
	}
	r.mu.Unlock()
	return n, err
}

// bufferedConn is a connection of which some data was already read. r returns
// that data, followed by the rest.
type bufferedConn struct {
	net.Conn
	r io.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *bufferedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// connListener hands connections that were already accepted to an [http.Server].
type connListener struct {
	ctx   context.Context
	addr  net.Addr
	conns chan net.Conn
}

func (l *connListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.ctx.Done():
		return nil, net.ErrClosed
	}
}

func (l *connListener) Close() error   { return nil }
func (l *connListener) Addr() net.Addr { return l.addr }
