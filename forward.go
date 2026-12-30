package main

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
)

// localForward is a local address of which all connections go to dst.
type localForward struct {
	listen string
	dst    destination
}

// parseForward parses the argument of --local, which has the syntax of ssh:
// [bind_address:]port:host:hostport, with IPv6 addresses in brackets.
func parseForward(s string) (localForward, error) {
	fields, ok := splitForward(s)
	if ok && len(fields) == 3 {
		fields = append([]string{"127.0.0.1"}, fields...)
	}
	if !ok || len(fields) != 4 {
		return localForward{}, fmt.Errorf("want [bind_address:]port:host:hostport, not %q", s)
	}
	bind, port := fields[0], fields[1]
	if bind == "*" {
		bind = "" // all interfaces, as is an empty address
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return localForward{}, fmt.Errorf("invalid local port %q", port)
	}
	dst, err := parseDestination(fields[2], fields[3])
	if err != nil {
		return localForward{}, err
	}
	return localForward{net.JoinHostPort(bind, port), dst}, nil
}

func ipv6Literal(host string) bool {
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Is6()
}

// splitForward splits s at colons that are not in brackets, which it removes.
func splitForward(s string) (fields []string, ok bool) {
	for {
		var field string
		if rest, bracketed := strings.CutPrefix(s, "["); bracketed {
			if field, s, ok = strings.Cut(rest, "]"); !ok {
				return nil, false
			}
			// Brackets quote IPv6 literals only. In particular, [] must
			// not turn into an empty bind address (all interfaces).
			if !ipv6Literal(field) {
				return nil, false
			}
			if s != "" && s[0] != ':' {
				return nil, false
			}
		} else {
			end := strings.IndexByte(s, ':')
			if end < 0 {
				end = len(s)
			}
			field, s = s[:end], s[end:]
			if strings.ContainsAny(field, "[]") {
				return nil, false
			}
		}
		fields = append(fields, field)
		if s == "" {
			return fields, true
		}
		s = s[1:]
	}
}

// Forward sends all connections accepted from l, which it closes, to dst until
// ctx is done. It returns after all connections are closed.
func (s *server) Forward(ctx context.Context, l net.Listener, dst destination) error {
	return s.accept(ctx, l, func(ctx context.Context, client net.Conn) {
		remote, err := s.connect(ctx, dst)
		if err != nil {
			_ = client.Close()
			return
		}
		s.tunnel(ctx, dst, client, remote)
	})
}
