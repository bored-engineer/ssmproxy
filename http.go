package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"sync"
	"time"
)

// httpHandler serves CONNECT requests, used for HTTPS and other protocols, and
// forwards plain HTTP requests.
type httpHandler struct {
	s         *server
	transport *http.Transport
	forward   *httputil.ReverseProxy
	tunnels   sync.WaitGroup // hijacked connections, unknown to http.Server
}

func (s *server) httpHandler() *httpHandler {
	h := &httpHandler{s: s}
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
			return s.connect(ctx, dst)
		},
		DisableCompression: true, // the client decides
		IdleConnTimeout:    30 * time.Second,
	}
	h.forward = &httputil.ReverseProxy{
		Transport:     h.transport,
		FlushInterval: -1,
		ErrorLog:      slog.NewLogLogger(s.log.Handler(), slog.LevelDebug),
		Rewrite: func(r *httputil.ProxyRequest) {
			// ReverseProxy sanitizes these for servers that trust it. A forward
			// proxy should pass on what the client sent.
			r.Out.URL.RawQuery = r.In.URL.RawQuery
			for _, name := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				if v, ok := r.In.Header[name]; ok {
					r.Out.Header[name] = v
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

// close waits for all tunnels, whose context must be done.
func (h *httpHandler) close() {
	h.tunnels.Wait()
	h.transport.CloseIdleConnections()
}

func (h *httpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodConnect:
		h.connect(w, r)
	case r.URL.Scheme == "http" && r.URL.Host != "":
		h.forward.ServeHTTP(w, r)
	default:
		// Includes requests by web pages that try to reach local servers.
		http.Error(w, "ssmproxy: this is a proxy, not a web server", http.StatusBadRequest)
	}
}

func (h *httpHandler) connect(w http.ResponseWriter, r *http.Request) {
	host, port, err := net.SplitHostPort(r.Host)
	if err != nil {
		http.Error(w, "ssmproxy: "+err.Error(), http.StatusBadRequest)
		return
	}
	dst, err := parseDestination(host, port)
	if err != nil {
		http.Error(w, "ssmproxy: "+err.Error(), http.StatusBadRequest)
		return
	}
	h.tunnels.Add(1)
	defer h.tunnels.Done()
	remote, err := h.s.connect(r.Context(), dst)
	if err != nil {
		badGateway(w, err)
		return
	}
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		_ = remote.Close()
		badGateway(w, err)
		return
	}
	// Reading EOF through rw would cancel the context of the request, and with it
	// the rest of the response. Only take what it has already read.
	early, _ := rw.Reader.Peek(rw.Reader.Buffered())
	client := &bufferedConn{Conn: conn, r: io.MultiReader(bytes.NewReader(early), conn)}
	if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		_ = conn.Close()
		_ = remote.Close()
		return
	}
	h.s.tunnel(r.Context(), dst, client, remote)
}

func badGateway(w http.ResponseWriter, err error) {
	http.Error(w, "ssmproxy: "+err.Error(), http.StatusBadGateway)
}
