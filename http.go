package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"
)

// httpHandler serves CONNECT requests, used for HTTPS and other protocols, and
// forwards plain HTTP requests.
type httpHandler struct {
	s         *server
	serveCtx  context.Context
	transport *http.Transport
	forward   *httputil.ReverseProxy

	mu      sync.Mutex
	closing bool
	active  sync.WaitGroup // all in-flight HTTP and CONNECT handlers
}

func (s *server) httpHandler(serveCtx context.Context) *httpHandler {
	h := &httpHandler{s: s, serveCtx: serveCtx}
	idleTimeout := 30 * time.Second
	if s.idle > 0 && s.idle < idleTimeout {
		idleTimeout = s.idle
	}
	h.transport = &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			dst, err := parseDestination(host, port)
			if err != nil {
				return nil, err
			}
			// Transport can keep dialing after the request has ended.
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := context.AfterFunc(serveCtx, cancel)
			defer stop()
			return s.connect(ctx, dst)
		},
		DisableCompression:    true, // the client decides
		IdleConnTimeout:       idleTimeout,
		ExpectContinueTimeout: time.Second,
	}
	h.forward = &httputil.ReverseProxy{
		Transport:     h.transport,
		FlushInterval: -1,
		ErrorLog:      slog.NewLogLogger(s.log.Handler(), slog.LevelDebug),
		Rewrite: func(r *httputil.ProxyRequest) {
			// ReverseProxy sanitizes these for servers that trust it. A forward
			// proxy should pass on what the client sent.
			r.Out.URL.RawQuery = r.In.URL.RawQuery
			forwardTrailers(r)
			for _, name := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				if v, ok := r.In.Header[name]; ok && !hopHeader(r.In.Header, name) {
					r.Out.Header[name] = slices.Clone(v)
				}
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			s.log.Debug("forwarding request", "host", r.URL.Host, "error", err)
			badGateway(w, err)
		},
	}
	return h
}

// Trailer values arrive at EOF, after ReverseProxy has cloned the request.
// Forward only fields announced by the client that belong at the destination.
func forwardTrailers(r *httputil.ProxyRequest) {
	if len(r.Out.Trailer) == 0 || r.Out.Body == nil {
		return
	}
	for name := range r.Out.Trailer {
		if hopHeader(r.In.Header, name) {
			delete(r.Out.Trailer, name)
		}
	}
	r.Out.Body = &trailerBody{r.Out.Body, r.In.Trailer, r.Out.Trailer}
}

type trailerBody struct {
	io.ReadCloser
	in, out http.Header
}

func (b *trailerBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		for name := range b.out {
			b.out[name] = slices.Clone(b.in[name])
		}
	}
	return n, err
}

// hopHeader reports whether a canonical header name applies only to this
// hop, either by definition or because it was named by Connection.
func hopHeader(header http.Header, name string) bool {
	switch name {
	case "Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
		"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade":
		return true
	}
	for _, line := range header.Values("Connection") {
		for token := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(strings.TrimSpace(token), name) {
				return true
			}
		}
	}
	return false
}

// clientKey is the context key of the connection of a request.
type clientKey struct{}

func (h *httpHandler) enter() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing {
		return false
	}
	h.active.Add(1)
	return true
}

// close waits for all handlers, whose context must be done.
func (h *httpHandler) close() {
	h.mu.Lock()
	h.closing = true
	h.mu.Unlock()
	h.active.Wait()
	h.transport.CloseIdleConnections()
}

// An empty defaultPort requires an explicit port, as for CONNECT.
func parseHTTPHost(hostport, defaultPort string) (destination, error) {
	host, port, err := net.SplitHostPort(hostport)
	if err != nil {
		if defaultPort == "" {
			return destination{}, err
		}
		host = hostport
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		} else if strings.Contains(host, ":") {
			return destination{}, err
		}
	}
	if port == "" {
		port = defaultPort
	}
	if strings.HasPrefix(hostport, "[") {
		addr, err := netip.ParseAddr(host)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return destination{}, fmt.Errorf("%w: host %q", errInvalidDestination, hostport)
		}
	}
	return parseDestination(host, port)
}

func (h *httpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.enter() {
		http.Error(w, "ssmproxy: server is closing", http.StatusServiceUnavailable)
		return
	}
	defer h.active.Done()
	switch {
	case r.Method == http.MethodConnect:
		h.connect(w, r)
	case r.URL.Scheme == "http" && r.URL.Host != "":
		if _, err := parseHTTPHost(r.URL.Host, "80"); err != nil {
			http.Error(w, "ssmproxy: "+err.Error(), http.StatusBadRequest)
			return
		}
		// If the connection is upgraded, http.Server no longer closes it, and
		// ReverseProxy may wait for the client to do so.
		if client, ok := r.Context().Value(clientKey{}).(net.Conn); ok {
			stop := context.AfterFunc(r.Context(), func() { _ = client.Close() })
			defer stop()
		}
		if r.Header.Get("Upgrade") != "" {
			w = upgradeWriter{w}
		}
		h.forward.ServeHTTP(w, r)
	default:
		// Includes requests by web pages that try to reach local servers.
		http.Error(w, "ssmproxy: this is a proxy, not a web server", http.StatusBadRequest)
	}
}

// ReverseProxy reads the hijacked connection directly after an upgrade.
// Include any bytes that net/http buffered while reading the headers.
type upgradeWriter struct{ http.ResponseWriter }

func (w upgradeWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	return &bufferedConn{Conn: conn, r: rw.Reader}, rw, nil
}

func (h *httpHandler) connect(w http.ResponseWriter, r *http.Request) {
	if r.URL.Scheme != "" || r.URL.Path != "" || r.URL.Host == "" || r.URL.User != nil || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.Opaque != "" {
		http.Error(w, "ssmproxy: invalid CONNECT target", http.StatusBadRequest)
		return
	}
	dst, err := parseHTTPHost(r.URL.Host, "")
	if err != nil {
		http.Error(w, "ssmproxy: "+err.Error(), http.StatusBadRequest)
		return
	}
	// net/http cancels the request when it reads EOF, even if the client
	// only half-closed while waiting for CONNECT. Keep the read side alive
	// through the dial and let relay handle EOF and server shutdown.
	remote, err := h.s.connect(h.serveCtx, dst)
	if err != nil {
		badGateway(w, err)
		return
	}
	client, _, err := upgradeWriter{w}.Hijack()
	if err != nil {
		_ = remote.Close()
		badGateway(w, err)
		return
	}
	if _, err := io.WriteString(client, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		_ = client.Close()
		_ = remote.Close()
		return
	}
	h.s.tunnel(h.serveCtx, dst, client, remote)
}

func badGateway(w http.ResponseWriter, err error) {
	http.Error(w, "ssmproxy: "+err.Error(), http.StatusBadGateway)
}
