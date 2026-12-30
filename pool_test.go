package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// Keep network I/O out of tests that advance the sharing timer with a fake clock.
type stubForwarder struct{ *fakeForwarder }

func (f *stubForwarder) Dial(context.Context) (net.Conn, error) { return &stubConn{}, nil }

func TestPoolWaitForAvailableSession(t *testing.T) {
	for _, tc := range []struct {
		name     string
		preload  int
		delay    time.Duration
		startErr error
	}{
		{"first session ready after sharing timeout", 0, shareAfter + time.Second, nil},
		{"failed start prefers busy session over queued start", 2, time.Second, errors.New("start failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dst := destination{"db.internal", 5432}
				delayedStart := 1
				if tc.preload > 0 {
					delayedStart = 2
				}
				var starts int
				p := newPool(func(ctx context.Context, _ destination) (forwarder, error) {
					starts++
					if starts == delayedStart {
						time.Sleep(tc.delay)
						if tc.startErr != nil {
							return nil, tc.startErr
						}
					} else if starts > 1 {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					done := make(chan struct{})
					return &stubForwarder{&fakeForwarder{done: done, end: func() { close(done) }}}, nil
				}, 0, slog.New(slog.DiscardHandler))
				defer p.Close()

				dial := func() <-chan error {
					result := make(chan error, 1)
					go func() {
						conn, err := p.Dial(t.Context(), dst)
						if err == nil {
							t.Cleanup(func() { conn.Close() })
						}
						result <- err
					}()
					synctest.Wait()
					return result
				}
				// With a busy first session, the queued third session has
				// fewer connections but must not be preferred on failure.
				for range tc.preload {
					if err := <-dial(); err != nil {
						t.Fatal(err)
					}
				}
				p.max = 3
				first, second := dial(), dial()
				time.Sleep(tc.delay)
				synctest.Wait()
				check := func(result <-chan error) {
					t.Helper()
					select {
					case err := <-result:
						if err != nil {
							t.Fatal(err)
						}
					default:
						t.Fatal("dial still waiting despite an available session")
					}
				}
				check(first)
				if tc.preload == 0 {
					check(second)
				}
			})
		})
	}
}
