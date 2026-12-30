// Command ssmproxy is an HTTP(S) and SOCKS5 proxy that connects to destinations
// from an EC2 instance, using AWS Systems Manager Session Manager. It can also
// forward local ports to fixed destinations, for clients without proxy support.
//
//	ssmproxy [flags] <target>...
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/bored-engineer/ssmsession"
	"github.com/spf13/pflag"
)

type options struct {
	targets []string
	listen  string
	locals  []localForward
	region  string
	profile string
	reason  string
	idle    time.Duration
	max     int
	fast    bool
	verbose bool
}

func main() {
	var o options
	pflag.CommandLine.SortFlags = false
	pflag.StringVar(&o.listen, "listen", "127.0.0.1:1080", "`address` to serve the HTTP and SOCKS5 proxy on, empty to disable")
	pflag.FuncP("local", "L", "forward a local port to a destination, as `[bind_address:]port:host:hostport`; may be repeated", func(s string) error {
		f, err := parseForward(s)
		if err == nil {
			o.locals = append(o.locals, f)
		}
		return err
	})
	pflag.StringVar(&o.region, "region", "", "AWS `region` of the instance (default from the environment or profile)")
	pflag.StringVar(&o.profile, "profile", "", "AWS shared config `profile`")
	pflag.StringVar(&o.reason, "reason", "", "`text` recorded in the SSM session history")
	pflag.DurationVar(&o.idle, "idle-timeout", 5*time.Minute, "close the session of a destination after this long without connections, 0 to disable")
	pflag.IntVar(&o.max, "sessions", 1, "use up to this `number` of sessions per destination, each with its own throughput limit")
	pflag.BoolVar(&o.fast, "fast", false, "disable the 1 MB/s limit on sending to a destination")
	pflag.BoolVarP(&o.verbose, "verbose", "v", false, "log every connection")
	pflag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: ssmproxy [flags] <target>...\n\n"+
			"A target is the ID of an instance, or selects one by VPC, subnet or security group ID,\n"+
			"private IPv4 address, Name tag, or any filter of EC2 such as tag:Role=bastion.\n\n")
		pflag.PrintDefaults()
	}
	pflag.Parse()
	if pflag.NArg() == 0 {
		pflag.Usage()
		os.Exit(2)
	}
	if o.max < 1 {
		fmt.Fprintln(os.Stderr, "ssmproxy: --sessions must be at least 1")
		os.Exit(2)
	}
	if o.idle < 0 {
		fmt.Fprintln(os.Stderr, "ssmproxy: --idle-timeout must not be negative")
		os.Exit(2)
	}
	if o.listen == "" && len(o.locals) == 0 {
		fmt.Fprintln(os.Stderr, "ssmproxy: nothing to listen on: set --listen or --local")
		os.Exit(2)
	}
	o.targets = pflag.Args()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	context.AfterFunc(ctx, stop) // a second signal exits immediately
	if err := run(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, "ssmproxy:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, o options) error {
	if o.listen == "" && len(o.locals) == 0 {
		return errors.New("nothing to listen on: set --listen or --local")
	}
	level := slog.LevelInfo
	if o.verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	target, filters, err := parseTargets(o.targets)
	if err != nil {
		return err
	}
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(o.region),
		config.WithSharedConfigProfile(o.profile),
		config.WithAssumeRoleCredentialOptions(func(o *stscreds.AssumeRoleOptions) {
			o.TokenProvider = stscreds.StdinTokenProvider // for profiles with mfa_serial
		}),
	)
	if err != nil {
		return err
	}
	if cfg.Region == "" {
		return errors.New("no AWS region is configured, use --region")
	}
	// Sessions are started on demand. Report missing or expired credentials now
	// rather than to the first client.
	if _, err := cfg.Credentials.Retrieve(ctx); err != nil {
		return fmt.Errorf("retrieving AWS credentials: %w", err)
	}

	sel := &selector{ec2: ec2.NewFromConfig(cfg), ssm: ssm.NewFromConfig(cfg), filters: filters, log: log, current: target}
	if target, err = sel.target(ctx); err != nil {
		return err
	}

	var l net.Listener
	if o.listen != "" {
		l, err = listen(o.listen, log)
		if err != nil {
			return err
		}
		defer l.Close()
	}
	locals := make(map[net.Listener]destination)
	for _, f := range o.locals {
		fl, err := listen(f.listen, log)
		if err != nil {
			return err
		}
		defer fl.Close()
		locals[fl] = f.dst
		log.Info("forwarding", "address", fl.Addr().String(), "destination", f.dst.String(), "target", target)
	}
	if l != nil {
		log.Info("listening", "http", "http://"+l.Addr().String(), "socks", "socks5h://"+l.Addr().String(), "target", target)
	}
	return serve(ctx, l, locals, cfg, sel, o, log)
}

func listen(address string, log *slog.Logger) (net.Listener, error) {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	if addr, ok := l.Addr().(*net.TCPAddr); ok && !addr.IP.IsLoopback() {
		log.Warn("there is no authentication and this address is reachable from other machines", "address", addr.String())
	}
	return l, nil
}

// serve runs the proxy on l, and forwards the connections of locals, until ctx is
// done.
func serve(ctx context.Context, l net.Listener, locals map[net.Listener]destination, cfg aws.Config, sel *selector, o options, log *slog.Logger, optFns ...func(*ssmsession.Options)) error {
	optFns = append([]func(*ssmsession.Options){func(opts *ssmsession.Options) {
		opts.Logger = log
		if o.fast {
			opts.SendInterval = 0
		}
	}}, optFns...)
	client := ssmsession.New(cfg, optFns...)
	p := newPool(func(ctx context.Context, dst destination) (forwarder, error) {
		// The pool starts one session at a time, as sel requires.
		return sel.forward(ctx, func(ctx context.Context, target string) (forwarder, error) {
			fwd, err := client.Forward(ctx, &ssmsession.ForwardInput{
				Target: target,
				Host:   dst.host,
				Port:   dst.port,
				Reason: o.reason,
			})
			if err != nil {
				return nil, err // not fwd, which would be a non-nil interface
			}
			return fwd, nil
		})
	}, o.idle, log)
	p.max = o.max
	defer p.Close()

	s := &server{dial: p.Dial, idle: o.idle, log: log}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	count := len(locals)
	if l != nil {
		count++
	}
	errc := make(chan error, count)
	if l != nil {
		go func() { errc <- s.Serve(ctx, l) }()
	}
	for fl, dst := range locals {
		go func() { errc <- s.Forward(ctx, fl, dst) }()
	}
	var err error
	for range count {
		err = errors.Join(err, <-errc)
		cancel() // if one fails, stop the others
	}
	return err
}
