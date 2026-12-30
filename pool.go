package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// startTimeout bounds starting an SSM session.
	startTimeout = 30 * time.Second
	// shareAfter is how long connections wait for a session to start if they
	// could use another one instead.
	shareAfter = 10 * time.Second
)

var (
	errInvalidDestination = errors.New("invalid destination")
	errSlowStart          = errors.New("the session is taking too long to start")
	errAbandoned          = errors.New("no connection is waiting for the session")
)

// destination is an address as seen from the instance. An empty host is the
// instance itself.
type destination struct {
	host string
	port int
}

func (d destination) String() string {
	host := d.host
	if host == "" {
		host = "localhost"
	}
	return net.JoinHostPort(host, strconv.Itoa(d.port))
}

// parseDestination validates and normalizes a destination requested by a proxy
// client. The host becomes a parameter of an SSM document, in which AWS expands
// expressions such as {{ssm:name}}, so only plain names and addresses may pass.
func parseDestination(host, port string) (destination, error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return destination{}, fmt.Errorf("%w: port %q", errInvalidDestination, port)
	}
	if addr, err := netip.ParseAddr(host); err == nil && addr.Zone() == "" {
		host = addr.Unmap().String()
	} else if validHostname(host) {
		host = strings.ToLower(strings.TrimSuffix(host, "."))
	} else {
		return destination{}, fmt.Errorf("%w: host %q", errInvalidDestination, host)
	}
	switch host {
	case "localhost", "127.0.0.1", "::1":
		host = ""
	}
	return destination{host, int(n)}, nil
}

func validHostname(host string) bool {
	host = strings.TrimSuffix(host, ".")
	if host == "" || len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, c := range []byte(label) {
			switch {
			case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '-', c == '_':
			default:
				return false
			}
		}
	}
	return true
}

// forwarder is the part of [*ssmsession.Forwarder] used by pool.
type forwarder interface {
	Dial(context.Context) (net.Conn, error)
	Done() <-chan struct{}
	Err() error
	CloseReason() string
	Close() error
}

// pool dials destinations through SSM. An SSM port forwarding session has a
// fixed destination but carries many connections, so the pool shares sessions
// between the connections to a destination, and closes them once they have had
// no connections for a while.
//
// The throughput of a session is limited, and connections can't move to another
// one later. A destination may therefore have up to max sessions, and gets
// another whenever all it has are in use. Connections wait for it, as those of a
// burst would otherwise all end up in the session that happens to be ready.
type pool struct {
	forward func(context.Context, destination) (forwarder, error)
	idle    time.Duration // 0 keeps sessions until Close
	max     int           // sessions per destination
	share   time.Duration // see shareAfter
	log     *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup // one per tunnel

	// starting is held while starting a session. AWS allows few starts per
	// second, and simultaneous ones can fail on Windows instances.
	starting chan struct{}

	mu      sync.Mutex
	tunnels map[destination][]*tunnel // oldest first, never empty
}

// tunnel is the session of a destination, which may still be starting.
type tunnel struct {
	dst    destination
	ctx    context.Context
	cancel context.CancelFunc

	ready chan struct{} // closed once fwd or err is set
	fwd   forwarder
	err   error

	// Protected by pool.mu.
	active      int // connections, including those being dialed
	timer       *time.Timer
	alternative chan struct{} // closed when another session for dst starts
}

func newPool(forward func(context.Context, destination) (forwarder, error), idle time.Duration, log *slog.Logger) *pool {
	ctx, cancel := context.WithCancel(context.Background())
	return &pool{
		forward:  forward,
		idle:     idle,
		max:      1,
		share:    shareAfter,
		log:      log,
		ctx:      ctx,
		cancel:   cancel,
		starting: make(chan struct{}, 1),
		tunnels:  map[destination][]*tunnel{},
	}
}

// Dial opens a connection to dst from the instance. The agent connects
// asynchronously: a refused connection is only reported by the first Read.
func (p *pool) Dial(ctx context.Context, dst destination) (net.Conn, error) {
	var startErr error // why a session could not be started
	for failures, retries := 0, 0; ; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t, err := p.acquire(dst, startErr == nil)
		if err != nil {
			return nil, err
		}
		if t == nil {
			return nil, startErr
		}
		t = p.wait(ctx, t, startErr)
		conn, err := t.dial(ctx)
		if err == nil {
			return &pooledConn{Conn: conn, release: sync.OnceFunc(func() { p.release(t) })}, nil
		}
		failed, ended := t.state()
		if ended {
			p.remove(t)
		}
		p.release(t)
		switch {
		case ctx.Err() != nil:
			return nil, err
		case p.ctx.Err() != nil:
			return nil, net.ErrClosed
		case failed && failures+1 < p.max:
			// Better to share one of the other sessions, if there are any.
			failures++
			startErr = err
		case ended && retries < p.max:
			// The session ended just before it was used, for example because of
			// the idle timeout of SSM. The others may have as well.
			retries++
		default:
			return nil, err
		}
	}
}

// Close terminates all sessions and waits for that to complete.
func (p *pool) Close() {
	p.mu.Lock()
	p.cancel() // with mu held, so that acquire cannot add to wg afterwards
	p.mu.Unlock()
	p.wg.Wait()
}

// acquire returns the session of dst with the fewest connections, or a new one
// if all are in use and start is set. It returns nil if there is none.
func (p *pool) acquire(dst destination, start bool) (*tunnel, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ctx.Err() != nil {
		return nil, net.ErrClosed
	}
	var t *tunnel
	for _, other := range p.tunnels[dst] {
		// Prefer the oldest, so that the others become idle if they are not needed.
		if t == nil || other.active < t.active {
			t = other
		}
	}
	if start && (t == nil || t.active > 0 && len(p.tunnels[dst]) < p.max) {
		t = &tunnel{dst: dst, ready: make(chan struct{})}
		// Not the context of the caller, as others may be waiting for it too.
		t.ctx, t.cancel = context.WithCancel(p.ctx)
		p.tunnels[dst] = append(p.tunnels[dst], t)
		p.wg.Go(func() { p.run(t) })
	}
	if t == nil {
		return nil, nil
	}
	t.use()
	return t, nil
}

// wait gives t a head start unless a previous start already failed. Once
// sharing is allowed, keep watching for alternatives: starts are serialized,
// so even the first session may still be pending when the timer fires.
func (p *pool) wait(ctx context.Context, t *tunnel, startErr error) *tunnel {
	if startErr == nil {
		timer := time.NewTimer(p.share)
		defer timer.Stop()
		select {
		case <-t.ready:
			return t
		case <-ctx.Done():
			return t
		case <-timer.C:
		}
	} else {
		p.log.Warn("using another session, as one could not be started", "destination", t.dst.String(), "error", startErr)
	}
	for !t.usable() {
		other, started := p.acquireReady(t)
		if other != nil {
			if startErr == nil {
				p.log.Warn("using another session", "destination", t.dst.String(), "error", errSlowStart)
			}
			p.release(t)
			return other
		}
		select {
		case <-t.ready:
			return t
		case <-ctx.Done():
			return t
		case <-started:
		}
	}
	return t
}

// acquireReady returns the least busy ready alternative, or a notification
// that one may be available. Subscribe under the same lock as the lookup.
func (p *pool) acquireReady(exclude *tunnel) (*tunnel, <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var t *tunnel
	for _, other := range p.tunnels[exclude.dst] {
		if other != exclude && other.usable() && (t == nil || other.active < t.active) {
			t = other
		}
	}
	if t != nil {
		t.use()
		return t, nil
	}
	if exclude.alternative == nil {
		exclude.alternative = make(chan struct{})
	}
	return nil, exclude.alternative
}

// use adds a connection to t. It is called with pool.mu held.
func (t *tunnel) use() {
	t.active++
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
}

func (p *pool) release(t *tunnel) {
	p.mu.Lock()
	defer p.mu.Unlock()
	t.active--
	if t.active > 0 || p.idle <= 0 || !slices.Contains(p.tunnels[t.dst], t) {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(p.idle, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if t.timer == timer && t.active == 0 {
			p.removeLocked(t)
			t.cancel()
		}
	})
	t.timer = timer
}

// remove prevents t from being used by any further Dial.
func (p *pool) remove(t *tunnel) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.removeLocked(t)
}

func (p *pool) removeLocked(t *tunnel) {
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
	tunnels := p.tunnels[t.dst]
	i := slices.Index(tunnels, t)
	if i < 0 {
		return
	}
	if len(tunnels) == 1 {
		delete(p.tunnels, t.dst)
		return
	}
	p.tunnels[t.dst] = slices.Delete(tunnels, i, i+1)
}

// run owns the session of t from start to termination.
func (p *pool) run(t *tunnel) {
	defer t.cancel()
	log := p.log.With("destination", t.dst.String())
	begin := time.Now()
	fwd, err := p.start(t)
	if err != nil {
		p.remove(t)
		t.err = err
		close(t.ready)
		return
	}
	log.Info("session started", "took", time.Since(begin).Round(time.Millisecond))
	p.mu.Lock()
	t.fwd = fwd
	close(t.ready)
	for _, other := range p.tunnels[t.dst] {
		if other.alternative != nil {
			close(other.alternative)
			other.alternative = nil
		}
	}
	p.mu.Unlock()

	ended := false
	select {
	case <-fwd.Done():
		ended = true
		// The agent explains why it refuses a destination.
		log.Warn("session ended", "reason", cmp.Or(fwd.CloseReason(), fmt.Sprint(fwd.Err())))
	case <-t.ctx.Done():
		log.Info("closing session")
	}
	t.cancel() // stop pending dials before waiting for the forwarder to close
	p.remove(t)
	if err := fwd.Close(); err != nil && ended {
		log.Debug("closing session", "error", err) // a consequence of the end
	} else if err != nil {
		log.Warn("closing session", "error", err)
	}
}

// start starts the session of t once no other is being started.
func (p *pool) start(t *tunnel) (forwarder, error) {
	select {
	case p.starting <- struct{}{}:
		defer func() { <-p.starting }()
	case <-t.ctx.Done():
		return nil, t.ctx.Err()
	}
	if p.abandoned(t) {
		return nil, errAbandoned
	}
	ctx, cancel := context.WithTimeout(t.ctx, startTimeout)
	defer cancel()
	return p.forward(ctx, t.dst)
}

// abandoned removes t if all connections that waited for it have given up, so
// that it does not hold up other sessions.
func (p *pool) abandoned(t *tunnel) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if t.active > 0 {
		return false
	}
	p.removeLocked(t)
	return true
}

func (t *tunnel) dial(ctx context.Context) (net.Conn, error) {
	select {
	case <-t.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if t.err != nil {
		return nil, t.err
	}
	// Dial may still be waiting for a stream when the session ends.
	// Cancel just this dial when either the caller or the session is done.
	dialCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(t.ctx, cancel)
	defer stop()
	conn, err := t.fwd.Dial(dialCtx)
	if err != nil {
		return nil, err
	}
	// A successful dial can race cancellation, including before the
	// AfterFunc above has run. Don't hand out a connection in that case.
	if err = ctx.Err(); err == nil && t.ctx.Err() != nil {
		err = net.ErrClosed
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// state reports whether the session of t failed to start, or did start but no
// longer accepts connections.
func (t *tunnel) state() (failed, ended bool) {
	select {
	case <-t.ready:
		return t.err != nil, t.err == nil && t.fwd.Err() != nil
	default:
		return false, false
	}
}

// usable reports whether t has a session that accepts connections.
func (t *tunnel) usable() bool {
	select {
	case <-t.ready:
		return t.err == nil && t.fwd.Err() == nil
	default:
		return false
	}
}

type pooledConn struct {
	net.Conn
	release func()
}

func (c *pooledConn) Close() error {
	defer c.release()
	return c.Conn.Close()
}
