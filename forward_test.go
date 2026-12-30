package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func TestParseForward(t *testing.T) {
	for _, tc := range []struct{ in, listen, dst string }{
		{"5432:db.internal:5432", "127.0.0.1:5432", "db.internal:5432"},
		{"0:localhost:80", "127.0.0.1:0", "localhost:80"},
		{"localhost:1:db:2", "localhost:1", "db:2"},
		{"*:1:db:2", ":1", "db:2"},
		{":1:db:2", ":1", "db:2"},
		{"[::1]:1:[fd00::1]:2", "[::1]:1", "[fd00::1]:2"},
		{"[fe80::1%en0]:1:db:2", "[fe80::1%en0]:1", "db:2"},
		{"1:[fd00::1]:2", "127.0.0.1:1", "[fd00::1]:2"},
		{in: ""},
		{in: "5432"},
		{in: "db:5432"},
		{in: "a:1:db:2:3"},
		{in: "x:db:2"},
		{in: "65536:db:2"},
		{in: "1:db:"},
		{in: "1::2"},
		{in: "1:fd00::1:2"},
		{in: "localhost]:1:db:2"},
		{in: "[]:1:db:2"},
		{in: "[*]:1:db:2"},
		{in: "[123]:db:2"},
		{in: "1:db:[2]"},
		{in: "1:[fd00::1:2"},
		{in: "1:[fd00::1]2"},
		{in: "1:{{ssm:a}}:2"},
	} {
		f, err := parseForward(tc.in)
		if tc.listen == "" {
			if err == nil {
				t.Errorf("%q: got %v, want an error", tc.in, f)
			}
		} else if err != nil || f.listen != tc.listen || f.dst.String() != tc.dst {
			t.Errorf("%q: got %s to %s, %v", tc.in, f.listen, f.dst, err)
		}
	}
}

func TestForward(t *testing.T) {
	// Like MySQL, the destination speaks first.
	origin, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer origin.Close()
	go func() {
		for {
			conn, err := origin.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				io.WriteString(conn, "hello")
				io.Copy(conn, conn)
			}()
		}
	}()
	ssm := &fakeSSM{}
	log := slog.New(slog.DiscardHandler)
	p := newPool(ssm.forward, 0, log)
	defer p.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		finished <- (&server{dial: p.Dial, log: log}).Forward(ctx, l, destination{"", origin.Addr().(*net.TCPAddr).Port})
	}()

	var conns []net.Conn
	for range 2 {
		conn := dialTCP(t, l.Addr().String())
		conns = append(conns, conn)
		io.WriteString(conn, " world")
		got := make([]byte, len("hello world"))
		if _, err := io.ReadFull(conn, got); err != nil || string(got) != "hello world" {
			t.Fatalf("got %q, %v", got, err)
		}
	}
	if n := len(ssm.started()); n != 1 {
		t.Errorf("%d sessions, want 1", n)
	}

	// Stopping closes open connections.
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Forward did not return")
	}
	for _, conn := range conns {
		if _, err := conn.Read(make([]byte, 1)); err == nil {
			t.Error("connection is still open")
		}
	}
}

func TestForwardStartFailure(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	p := newPool((&fakeSSM{err: errors.New("TargetNotConnected")}).forward, 0, log)
	defer p.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		finished <- (&server{dial: p.Dial, log: log}).Forward(ctx, l, destination{"db", 1})
	}()
	if _, err := dialTCP(t, l.Addr().String()).Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("got %v, want the connection to be closed", err)
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Forward did not return")
	}
}

func TestServeWithoutProxy(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	locals := map[net.Listener]destination{l: {"db.internal", 5432}}
	log := slog.New(slog.DiscardHandler)
	finished := make(chan error, 1)
	go func() {
		finished <- serve(ctx, nil, locals, aws.Config{}, &selector{current: "i-1"}, options{max: 1}, log)
	}()
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Errorf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
}
