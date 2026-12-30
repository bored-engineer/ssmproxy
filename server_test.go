package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bored-engineer/ssmsession"
)

// scriptedListener returns a sequence of accept errors. A final closed error
// makes any unwanted retries visible without hanging the test.
type scriptedListener struct {
	errs []error
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	if len(l.errs) == 0 {
		return nil, net.ErrClosed
	}
	err := l.errs[0]
	l.errs = l.errs[1:]
	return nil, &net.OpError{Op: "accept", Net: "tcp", Err: err}
}

func (*scriptedListener) Addr() net.Addr { return &net.TCPAddr{} }
func (*scriptedListener) Close() error   { return nil }

func TestAcceptStopsOnPermanentError(t *testing.T) {
	fatal := errors.New("listener failed")
	l := &scriptedListener{errs: []error{syscall.EMFILE, fatal}}
	s := &server{log: slog.New(slog.DiscardHandler)}
	if err := s.Serve(t.Context(), l); !errors.Is(err, fatal) {
		t.Fatalf("got %v, want the permanent listener error", err)
	}
}

func TestRelayReportsUploadFailure(t *testing.T) {
	for _, want := range []error{ssmsession.ErrConnectionRefused, io.ErrShortWrite} {
		t.Run(want.Error(), func(t *testing.T) {
			write := make(chan struct{})
			client := &stubConn{
				read: func(b []byte) (int, error) { return copy(b, "hello"), io.EOF },
			}
			remote := &stubConn{
				read: func([]byte) (int, error) {
					<-write
					return 0, io.EOF
				},
				write: func([]byte) (int, error) {
					close(write)
					return 0, want
				},
			}
			if err := relay(t.Context(), client, remote); !errors.Is(err, want) {
				t.Fatalf("relay returned %v, want %v", err, want)
			}
		})
	}
}

type noDeadlineConn struct{ net.Conn }

func (*noDeadlineConn) SetReadDeadline(time.Time) error { return errors.ErrUnsupported }

func TestRelayLinger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		remote, peer := net.Pipe()
		defer peer.Close()
		var response string
		client := &stubConn{
			read: func([]byte) (int, error) { return 0, io.EOF },
			write: func(b []byte) (int, error) {
				// Backpressure from the client isn't silence from the remote.
				time.Sleep(2 * lingerTimeout)
				response += string(b)
				return len(b), nil
			},
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- relay(ctx, client, &noDeadlineConn{remote}) }()
		synctest.Wait()
		for _, part := range []string{"hello", " world"} {
			time.Sleep(lingerTimeout / 2)
			if _, err := io.WriteString(peer, part); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			time.Sleep(2 * lingerTimeout)
			synctest.Wait()
		}
		time.Sleep(lingerTimeout)
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil || response != "hello world" {
				t.Errorf("got %q, %v, want full response and clean EOF", response, err)
			}
		default:
			t.Fatal("relay is still waiting after the linger timeout")
		}
	})
}
