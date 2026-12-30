package main

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"
)

func TestParseOptions(t *testing.T) {
	o, err := parseOptions([]string{"bastion"}, io.Discard)
	if err != nil || o.listen != "127.0.0.1:1080" || o.idle != 5*time.Minute || o.max != 1 || len(o.locals) != 0 {
		t.Fatalf("defaults: %+v, %v", o, err)
	}
	o, err = parseOptions([]string{
		"--listen=", "-L", "5432:db:5432", "bastion", "--local=[::1]:0:[fd00::1]:443",
		"--idle-timeout=0", "--sessions", "3", "tag:Role=web", "--fast", "-v",
	}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	want := []localForward{{"127.0.0.1:5432", destination{"db", 5432}}, {"[::1]:0", destination{"fd00::1", 443}}}
	if !slices.Equal(o.locals, want) || !slices.Equal(o.targets, []string{"bastion", "tag:Role=web"}) ||
		o.listen != "" || o.idle != 0 || o.max != 3 || !o.fast || !o.verbose {
		t.Fatalf("forward-only options: %+v", o)
	}
	for _, address := range []string{"[::1]:0", "[fe80::1%en0]:1080", ":1080", "localhost:1080"} {
		o, err := parseOptions([]string{"--listen", address, "bastion"}, io.Discard)
		if err != nil || o.listen != address {
			t.Errorf("--listen %q: got %q, %v", address, o.listen, err)
		}
	}
}

func TestVersionOption(t *testing.T) {
	// Needs neither a target nor otherwise valid options.
	for _, args := range [][]string{{"--version"}, {"--version", "--listen="}} {
		if o, err := parseOptions(args, io.Discard); err != nil || !o.version {
			t.Errorf("%q: %+v, %v", args, o, err)
		}
	}
	if buildVersion() == "" {
		t.Error("empty version")
	}
}

func TestOptionErrors(t *testing.T) {
	for _, args := range [][]string{
		{}, {"--sessions=0", "bastion"}, {"--idle-timeout=-1s", "bastion"},
		{"--listen=", "bastion"}, {"--listen=[]:1080", "bastion"}, {"--listen=localhost", "bastion"},
		{"-L", "[]:1:db:2", "bastion"}, {"--unknown", "bastion"},
	} {
		if _, err := parseOptions(args, io.Discard); err == nil || errors.Is(err, pflag.ErrHelp) {
			t.Errorf("%q: expected usage error, got %v", args, err)
		}
	}
	var usage bytes.Buffer
	if _, err := parseOptions([]string{"--help"}, &usage); !errors.Is(err, pflag.ErrHelp) ||
		!strings.Contains(usage.String(), "usage: ssmproxy") || !strings.Contains(usage.String(), "--local") {
		t.Errorf("help: %q, %v", usage.String(), err)
	}
}
