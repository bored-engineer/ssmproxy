package main

import (
	"bytes"
	"errors"
	"io"
	"reflect"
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

func TestEphemeralOptions(t *testing.T) {
	o, err := parseOptions([]string{"--ephemeral", "vpc-01234567"}, io.Discard)
	if err != nil || !o.ephemeral || o.launch.instanceType != "t4g.nano" || o.launch.image != "" || o.launch.lifetime != 12*time.Hour {
		t.Errorf("defaults: %+v, %v", o, err)
	}
	o, err = parseOptions([]string{
		"--ephemeral", "--ephemeral-type=t3.nano", "--ephemeral-ami", "ami-1", "--ephemeral-instance-profile=ssm",
		"--ephemeral-tag", "Owner=me", "--ephemeral-tag=a=b=c", "--ephemeral-tag", "empty=", "--ephemeral-lifetime=1h", "vpc-01234567",
	}, io.Discard)
	want := ephemeralOptions{"t3.nano", "ami-1", "ssm", map[string]string{"Owner": "me", "a": "b=c", "empty": ""}, time.Hour}
	if err != nil || !reflect.DeepEqual(o.launch, want) {
		t.Errorf("got %+v, %v, want %+v", o.launch, err, want)
	}
	for _, args := range [][]string{
		{"--ephemeral"}, {"--ephemeral-type=t3.nano"}, {"--ephemeral-tag=a=b"}, {"--ephemeral", "--ephemeral-tag=a"},
		{"--ephemeral", "--ephemeral-tag==b"}, {"--ephemeral", "--ephemeral-lifetime=0"}, {"--ephemeral", "--ephemeral-type="},
	} {
		if len(args) > 1 || args[0] != "--ephemeral" {
			args = append(args, "vpc-01234567")
		}
		if _, err := parseOptions(args, io.Discard); err == nil {
			t.Errorf("%q: expected an error", args)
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
