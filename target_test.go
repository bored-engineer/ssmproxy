package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/smithy-go"
)

func TestParseTargets(t *testing.T) {
	const (
		instance = "i-0123456789abcdef0"
		vpc      = "vpc-0123456789abcdef0"
	)
	for _, tc := range []struct {
		args, id, filters string // args are separated by spaces
	}{
		{instance, instance, ""},
		{"mi-0123456789abcdef0", "mi-0123456789abcdef0", ""},
		{"ecs:cluster_task_runtime", "ecs:cluster_task_runtime", ""},
		{"ecs:", "", ""},
		{vpc, "", "vpc-id=" + vpc},
		{"subnet-01234567", "", "subnet-id=subnet-01234567"},
		{"sg-01234567", "", "instance.group-id=sg-01234567"},
		{"10.0.0.1", "", "private-ip-address=10.0.0.1"},
		{"bastion-*", "", "tag:Name=bastion-*"},
		{"vpc-prod", "", "tag:Name=vpc-prod"}, // not an ID
		{"mi-gateway", "", "tag:Name=mi-gateway"},
		{"tag:a=b=c", "", "tag:a=b=c"},
		{vpc + " tag:Role=bastion", "", "vpc-id=" + vpc + " tag:Role=bastion"},
		{"tag:Role=a " + vpc + " tag:Role=b", "", "tag:Role=a,b vpc-id=" + vpc},
		{instance + " i-01234567", "", "instance-id=" + instance + ",i-01234567"},
		{instance + " " + vpc, "", "instance-id=" + instance + " vpc-id=" + vpc},
		{vpc + " mi-0123456789abcdef0", "", ""},
		{"vpc-id=", "", ""},
		{"=a", "", ""},
		{"instance-state-name=stopped", "", ""},
		{"", "", ""},
	} {
		id, filters, err := parseTargets(strings.Split(tc.args, " "))
		if (err == nil) != (tc.id != "" || tc.filters != "") {
			t.Errorf("%q: error %v", tc.args, err)
		}
		if got := formatFilters(filters); id != tc.id || got != tc.filters {
			t.Errorf("%q: got %q, %q, want %q, %q", tc.args, id, got, tc.id, tc.filters)
		}
	}
}

// fakeInstances implements the APIs of EC2, with a page per instance, and SSM.
type fakeInstances struct {
	instances []ec2types.Instance
	offline   []string
	agent     string
	ec2Calls  int // for the first page
	ssmCalls  int
	filters   []ec2types.Filter
}

func (f *fakeInstances) DescribeInstances(_ context.Context, in *ec2.DescribeInstancesInput, _ ...func(*ec2.Options)) (*ec2.DescribeInstancesOutput, error) {
	page := 0
	if in.NextToken == nil {
		f.ec2Calls++
		f.filters = in.Filters
	} else if _, err := fmt.Sscan(*in.NextToken, &page); err != nil {
		return nil, err
	}
	out := &ec2.DescribeInstancesOutput{}
	if page < len(f.instances) {
		out.Reservations = []ec2types.Reservation{{Instances: f.instances[page : page+1]}}
	}
	if page+1 < len(f.instances) {
		out.NextToken = aws.String(fmt.Sprint(page + 1))
	}
	return out, nil
}

func (f *fakeInstances) DescribeInstanceInformation(_ context.Context, in *ssm.DescribeInstanceInformationInput, _ ...func(*ssm.Options)) (*ssm.DescribeInstanceInformationOutput, error) {
	f.ssmCalls++
	if len(in.Filters) != 1 || *in.Filters[0].Key != "InstanceIds" || len(in.Filters[0].Values) > 50 {
		return nil, fmt.Errorf("unexpected filters %v", in.Filters)
	}
	out := &ssm.DescribeInstanceInformationOutput{}
	for _, id := range in.Filters[0].Values {
		status := ssmtypes.PingStatusOnline
		if slices.Contains(f.offline, id) {
			status = ssmtypes.PingStatusConnectionLost
		}
		if strings.HasPrefix(id, "unmanaged") {
			continue
		}
		out.InstanceInformationList = append(out.InstanceInformationList, ssmtypes.InstanceInformation{
			InstanceId: &id, PingStatus: status, AgentVersion: aws.String(cmp.Or(f.agent, "3.3.40.0")),
		})
	}
	return out, nil
}

// launched returns an instance that was launched some days after the others.
func launched(id string, day int) ec2types.Instance {
	return ec2types.Instance{InstanceId: &id, LaunchTime: aws.Time(time.Date(2026, 1, day, 0, 0, 0, 0, time.UTC))}
}

func newSelector(f *fakeInstances) *selector {
	return &selector{
		ec2: f, ssm: f, log: slog.New(slog.DiscardHandler),
		filters: []ec2types.Filter{{Name: aws.String("vpc-id"), Values: []string{"vpc-1"}}},
	}
}

func TestSelect(t *testing.T) {
	spot := launched("spot", 1)
	spot.InstanceLifecycle = ec2types.InstanceLifecycleTypeSpot
	many := []ec2types.Instance{launched("last", 31)}
	for n := range 120 {
		many = append(many, launched(fmt.Sprintf("unmanaged%d", n), 1))
	}
	for name, tc := range map[string]struct {
		fake fakeInstances
		want string // an ID, or part of an error if it contains spaces
	}{
		"longest running":       {fakeInstances{instances: []ec2types.Instance{launched("b", 3), launched("c", 2), launched("a", 4)}}, "c"},
		"same launch time":      {fakeInstances{instances: []ec2types.Instance{launched("b", 1), launched("a", 1)}}, "a"},
		"spot is a last resort": {fakeInstances{instances: []ec2types.Instance{spot, launched("a", 9)}}, "a"},
		"only spot":             {fakeInstances{instances: []ec2types.Instance{spot}}, "spot"},
		"offline":               {fakeInstances{instances: []ec2types.Instance{launched("a", 1), launched("b", 2)}, offline: []string{"a"}}, "b"},
		"unmanaged":             {fakeInstances{instances: []ec2types.Instance{launched("unmanaged", 1), launched("b", 2)}}, "b"},
		"many":                  {fakeInstances{instances: many}, "last"},
		"no match":              {fakeInstances{}, "no running instance matches vpc-id=vpc-1"},
		"none online":           {fakeInstances{instances: []ec2types.Instance{launched("a", 1)}, offline: []string{"a"}}, "none of the 1 running instances"},
		"old agent":             {fakeInstances{instances: []ec2types.Instance{launched("a", 1)}, agent: "3.1.1260.0"}, "none of the 1 running instances"},
		"oldest usable agent":   {fakeInstances{instances: []ec2types.Instance{launched("a", 1)}, agent: "3.1.1374.0"}, "a"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSelector(&tc.fake)
			got, err := s.target(t.Context())
			if strings.Contains(tc.want, " ") {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("got %q, %v, want error %q", got, err, tc.want)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Errorf("got %q, %v, want %q", got, err, tc.want)
			}
			if f := formatFilters(tc.fake.filters); f != "vpc-id=vpc-1 instance-state-name=running" {
				t.Errorf("filters are %s", f)
			}
			// The choice is kept.
			if _, err := s.target(t.Context()); err != nil || tc.fake.ec2Calls != 1 {
				t.Errorf("%d lookups, %v", tc.fake.ec2Calls, err)
			}
		})
	}
}

func TestSelectorForward(t *testing.T) {
	gone := fmt.Errorf("starting session: %w", &ssmtypes.TargetNotConnected{})
	abc := func() *fakeInstances {
		return &fakeInstances{instances: []ec2types.Instance{launched("a", 1), launched("b", 2), launched("c", 3)}}
	}
	// starter returns a start function that fails for the instances in errs.
	starter := func(errs map[string]error) (func(context.Context, string) (forwarder, error), *[]string) {
		var calls []string
		return func(_ context.Context, id string) (forwarder, error) {
			calls = append(calls, id)
			if err := errs[id]; err != nil {
				return nil, err
			}
			return &fakeForwarder{}, nil
		}, &calls
	}

	t.Run("unreachable instances are replaced", func(t *testing.T) {
		s := newSelector(abc())
		errs := map[string]error{"a": gone, "b": gone}
		start, calls := starter(errs)
		for range 2 {
			if _, err := s.forward(t.Context(), start); err != nil {
				t.Fatal(err)
			}
		}
		// Once c is gone too, the one that failed first is tried first.
		delete(errs, "a")
		errs["c"] = gone
		if _, err := s.forward(t.Context(), start); err != nil {
			t.Fatal(err)
		}
		if want := []string{"a", "b", "c", "c", "c", "a"}; !slices.Equal(*calls, want) {
			t.Errorf("tried %v, want %v", *calls, want)
		}
	})

	t.Run("all unreachable", func(t *testing.T) {
		f := abc()
		s := newSelector(f)
		start, calls := starter(map[string]error{"a": gone, "b": gone, "c": gone})
		_, err := s.forward(t.Context(), start)
		if e := (*ssmtypes.TargetNotConnected)(nil); !errors.As(err, &e) {
			t.Errorf("got %v", err)
		}
		if want := []string{"a", "b", "c"}; !slices.Equal(*calls, want) {
			t.Errorf("tried %v, want %v", *calls, want)
		}
		if f.ec2Calls != 1 {
			t.Errorf("ec2Calls = %d, want 1", f.ec2Calls)
		}
		if s.current != "" {
			t.Errorf("s.current = %q, want empty", s.current)
		}
		// A new healthy instance is picked immediately without retrying a.
		f.instances = append(f.instances, launched("d", 4))
		if _, err := s.forward(t.Context(), start); err != nil {
			t.Fatalf("expected recovery on d, got %v", err)
		}
		if want := []string{"a", "b", "c", "d"}; !slices.Equal(*calls, want) {
			t.Errorf("tried %v, want %v", *calls, want)
		}
	})

	t.Run("single dial fails over when first instance hangs", func(t *testing.T) {
		orig := attemptTimeout
		attemptTimeout = 20 * time.Millisecond
		t.Cleanup(func() { attemptTimeout = orig })
		s := newSelector(abc())
		var calls []string
		fwd, err := s.forward(t.Context(), func(ctx context.Context, id string) (forwarder, error) {
			calls = append(calls, id)
			if id == "a" {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &fakeForwarder{}, nil
		})
		if err != nil || fwd == nil {
			t.Fatalf("got %v, %v, want success on b", fwd, err)
		}
		if want := []string{"a", "b"}; !slices.Equal(calls, want) {
			t.Errorf("tried %v, want %v", calls, want)
		}
		if s.current != "b" {
			t.Errorf("s.current = %q, want b", s.current)
		}
	})

	t.Run("single instance is not clamped by attemptTimeout", func(t *testing.T) {
		orig := attemptTimeout
		attemptTimeout = 10 * time.Millisecond
		t.Cleanup(func() { attemptTimeout = orig })
		s := newSelector(&fakeInstances{instances: []ec2types.Instance{launched("a", 1)}})
		start := func(ctx context.Context, id string) (forwarder, error) {
			select {
			case <-time.After(30 * time.Millisecond):
				return &fakeForwarder{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		// Initial discovery path (s.current == "").
		if _, err := s.forward(t.Context(), start); err != nil {
			t.Fatalf("initial forward failed: %v", err)
		}
		// Subsequent call with s.current == "a".
		if _, err := s.forward(t.Context(), start); err != nil {
			t.Fatalf("subsequent forward failed: %v", err)
		}
	})

	t.Run("alternatives in later batches", func(t *testing.T) {
		orig := attemptTimeout
		attemptTimeout = 20 * time.Millisecond
		t.Cleanup(func() { attemptTimeout = orig })
		slow := func(ctx context.Context, id string) (forwarder, error) {
			delay := time.Duration(0)
			if id == "a" {
				delay = 60 * time.Millisecond
			}
			select {
			case <-time.After(delay):
				return &fakeForwarder{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		instances := []ec2types.Instance{launched("a", 1)}
		for n := range 70 {
			instances = append(instances, launched(fmt.Sprintf("unmanaged%d", n), 2))
		}
		// None of them is usable, so there is no reason to give up on a.
		for _, selected := range []bool{false, true} {
			s := newSelector(&fakeInstances{instances: instances})
			if selected {
				if _, err := s.target(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.forward(t.Context(), slow); err != nil || s.current != "a" {
				t.Errorf("selected %t: got %q, %v, want a", selected, s.current, err)
			}
		}
		// Unlike here.
		s := newSelector(&fakeInstances{instances: append(slices.Clone(instances), launched("z", 3))})
		if _, err := s.forward(t.Context(), slow); err != nil || s.current != "z" {
			t.Errorf("got %q, %v, want z", s.current, err)
		}
	})

	t.Run("other errors are reported", func(t *testing.T) {
		s := newSelector(abc())
		denied := errors.New("AccessDeniedException")
		start, calls := starter(map[string]error{"a": denied})
		_, err := s.forward(t.Context(), start)
		if !errors.Is(err, denied) || !strings.Contains(err.Error(), "instance a") || len(*calls) != 1 {
			t.Errorf("got %v after trying %v", err, *calls)
		}
	})

	t.Run("a timeout of AWS is not blamed on the instance", func(t *testing.T) {
		s := newSelector(abc())
		start, _ := starter(map[string]error{"a": fmt.Errorf("starting session: %w",
			&smithy.OperationError{ServiceID: "SSM", OperationName: "StartSession", Err: context.DeadlineExceeded})})
		if _, err := s.forward(t.Context(), start); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v", err)
		}
		if id, err := s.target(t.Context()); id != "a" {
			t.Errorf("got %q, %v, want a", id, err)
		}
	})

	t.Run("a timeout affects the next session", func(t *testing.T) {
		s := newSelector(abc())
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		_, err := s.forward(ctx, func(ctx context.Context, _ string) (forwarder, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v", err)
		}
		if id, err := s.target(t.Context()); id != "b" {
			t.Errorf("got %q, %v, want b", id, err)
		}
	})

	t.Run("a fixed target is never replaced", func(t *testing.T) {
		s := &selector{current: "i-1"} // without APIs, as no permissions are needed
		start, calls := starter(map[string]error{"i-1": gone})
		for range 2 {
			if _, err := s.forward(t.Context(), start); !errors.Is(err, gone) {
				t.Errorf("got %v", err)
			}
		}
		if want := []string{"i-1", "i-1"}; !slices.Equal(*calls, want) {
			t.Errorf("tried %v, want %v", *calls, want)
		}
	})
}

func TestSupportedAgent(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    bool
	}{
		{"", false},
		{"3.1.1260.0", false},
		{"3.1.1374", true},
		{"3.1.1374.0", true},
		{"3.2", true},
		{"4", true},
		{"3.1.1374.-1", false},
		{"3.1.1374.0-rc1", false},
	} {
		if got := supportedAgent(tc.version); got != tc.want {
			t.Errorf("supportedAgent(%q) = %v, want %v", tc.version, got, tc.want)
		}
	}
}

func TestSoleReplacementGetsFullTimeout(t *testing.T) {
	f := &fakeInstances{instances: []ec2types.Instance{launched("a", 1), launched("b", 2)}}
	s := newSelector(f)
	if _, err := s.target(t.Context()); err != nil {
		t.Fatal(err)
	}
	// The old instance was terminated. After failover only b is left.
	f.instances = f.instances[1:]
	start := func(ctx context.Context, id string) (forwarder, error) {
		if id == "a" {
			return nil, &ssmtypes.TargetNotConnected{}
		}
		if _, ok := ctx.Deadline(); ok {
			t.Error("sole remaining instance got a shortened timeout")
		}
		return &fakeForwarder{}, nil
	}
	for range 2 {
		if _, err := s.forward(t.Context(), start); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDuplicateInstancesAcrossPages(t *testing.T) {
	f := &fakeInstances{instances: []ec2types.Instance{launched("a", 1), launched("a", 1), launched("b", 2)}}
	s := newSelector(f)
	var calls []string
	_, err := s.forward(t.Context(), func(_ context.Context, id string) (forwarder, error) {
		calls = append(calls, id)
		if id == "a" {
			return nil, &ssmtypes.TargetNotConnected{}
		}
		return &fakeForwarder{}, nil
	})
	if err != nil || !slices.Equal(calls, []string{"a", "b"}) {
		t.Fatalf("tried %v, %v, want a then b", calls, err)
	}
}
