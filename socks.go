package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/bored-engineer/ssmsession"
)

// SOCKS5, see RFC 1928.
const (
	socksVersion = 5

	socksNoAuth       = 0x00
	socksNoAcceptable = 0xff

	socksConnect = 1

	socksIPv4   = 1
	socksDomain = 3
	socksIPv6   = 4

	socksSucceeded          = 0
	socksGeneralFailure     = 1
	socksHostUnreachable    = 4
	socksConnectionRefused  = 5
	socksUnsupportedCommand = 7
	socksUnsupportedAddress = 8
)

// socksError is a failure that is reported to the client.
type socksError struct {
	code byte
	err  error
}

func (e *socksError) Error() string { return e.err.Error() }
func (e *socksError) Unwrap() error { return e.err }

// serveSOCKS serves and closes client, which has a deadline for the handshake.
func (s *server) serveSOCKS(ctx context.Context, client *bufferedConn) {
	defer client.Close()
	dst, err := socksHandshake(client)
	if err != nil {
		s.log.Debug("SOCKS handshake", "client", client.RemoteAddr().String(), "error", err)
		if se := (*socksError)(nil); errors.As(err, &se) {
			_ = socksReply(client, se.code)
		}
		return
	}
	_ = client.SetDeadline(time.Time{})
	remote, err := s.connect(ctx, dst)
	if err != nil {
		_ = socksReply(client, socksDialCode(err))
		return
	}
	if err := socksReply(client, socksSucceeded); err != nil {
		_ = remote.Close()
		return
	}
	s.tunnel(ctx, dst, client, remote)
}

// socksHandshake negotiates the authentication and reads the request.
func socksHandshake(rw io.ReadWriter) (destination, error) {
	var none destination
	var hello [2]byte // version, number of methods
	if _, err := io.ReadFull(rw, hello[:]); err != nil {
		return none, err
	}
	if hello[0] != socksVersion {
		return none, fmt.Errorf("unexpected version %d", hello[0])
	}
	methods := make([]byte, hello[1])
	if _, err := io.ReadFull(rw, methods); err != nil {
		return none, err
	}
	if !bytes.Contains(methods, []byte{socksNoAuth}) {
		_, _ = rw.Write([]byte{socksVersion, socksNoAcceptable})
		return none, errors.New("the client requires authentication")
	}
	if _, err := rw.Write([]byte{socksVersion, socksNoAuth}); err != nil {
		return none, err
	}

	var req [4]byte // version, command, reserved, address type
	if _, err := io.ReadFull(rw, req[:]); err != nil {
		return none, err
	}
	if req[0] != socksVersion {
		return none, fmt.Errorf("unexpected version %d", req[0])
	}
	var size int
	switch req[3] {
	case socksIPv4:
		size = net.IPv4len
	case socksIPv6:
		size = net.IPv6len
	case socksDomain:
		var n [1]byte
		if _, err := io.ReadFull(rw, n[:]); err != nil {
			return none, err
		}
		size = int(n[0])
	default:
		return none, &socksError{socksUnsupportedAddress, fmt.Errorf("unsupported address type %d", req[3])}
	}
	buf := make([]byte, size+2)
	if _, err := io.ReadFull(rw, buf); err != nil {
		return none, err
	}
	// Checked last, because closing with unread data could lose the reply.
	if req[2] != 0 {
		return none, &socksError{socksGeneralFailure, errors.New("nonzero reserved byte")}
	}
	if req[1] != socksConnect {
		return none, &socksError{socksUnsupportedCommand, fmt.Errorf("unsupported command %d", req[1])}
	}
	host := string(buf[:size])
	if req[3] != socksDomain {
		addr, _ := netip.AddrFromSlice(buf[:size])
		host = addr.String()
	}
	dst, err := parseDestination(host, strconv.Itoa(int(binary.BigEndian.Uint16(buf[size:]))))
	if err != nil {
		return none, &socksError{socksGeneralFailure, err}
	}
	return dst, nil
}

func socksDialCode(err error) byte {
	switch {
	case errors.Is(err, ssmsession.ErrConnectionRefused):
		return socksConnectionRefused
	case errors.Is(err, context.DeadlineExceeded):
		return socksHostUnreachable
	}
	return socksGeneralFailure
}

// socksReply sends a reply without a bound address, which is not known.
func socksReply(w io.Writer, code byte) error {
	_, err := w.Write([]byte{socksVersion, code, 0, socksIPv4, 0, 0, 0, 0, 0, 0})
	return err
}
