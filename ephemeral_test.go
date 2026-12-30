package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/smithy-go"
)

func TestParsePlacement(t *testing.T) {
	for args, want := range map[string]string{ // empty if invalid
		"vpc-01234567":                                  "{vpc-01234567 [] []}",
		"subnet-01234567 subnet-89abcdef":               "{ [subnet-01234567 subnet-89abcdef] []}",
		"sg-01234567 vpc-01234567 sg-89abcdef":          "{vpc-01234567 [] [sg-01234567 sg-89abcdef]}",
		"vpc-01234567 subnet-01234567 vpc-01234567":     "{vpc-01234567 [subnet-01234567] []}",
		"vpc-01234567 vpc-89abcdef":                     "",
		"sg-01234567":                                   "",
		"i-01234567":                                    "",
		"vpc-01234567 i-01234567":                       "",
		"vpc-prod":                                      "",
		"vpc-01234567 tag:Role=bastion":                 "",
		"mi-0123456789abcdef0":                          "",
		"vpc-01234567 ecs:cluster_task_runtime":         "",
		"vpc-01234567 availability-zone=us-east-1a":     "",
		"subnet-01234567 vpc-0123456789abcdef0 bastion": "",
	} {
		p, err := parsePlacement(strings.Split(args, " "))
		if got := fmt.Sprint(p); (err == nil) != (want != "") || err == nil && got != want {
			t.Errorf("%q: got %s, %v, want %q", args, got, err, want)
		}
	}
}

func apiError(code string) error { return &smithy.GenericAPIError{Code: code, Message: "failed"} }

// fakeCloud has a VPC of which all route tables and subnets are given.
type fakeCloud struct {
	subnets  []ec2types.Subnet
	tables   []ec2types.RouteTable
	role     string // of instances without instance profile
	roleErr  error
	arch     ec2types.ArchitectureType
	launch   func(context.Context, *ec2.RunInstancesInput) error
	state    func() (*ec2types.InstanceState, error)
	online   func() bool
	status   func() ssmtypes.ConnectionStatus
	stopErrs []error // of the first requests to terminate

	launches   []*ec2.RunInstancesInput
	terminated []string
	stopCalls  int
}

func (f *fakeCloud) DescribeSubnets(_ context.Context, in *ec2.DescribeSubnetsInput, _ ...func(*ec2.Options)) (*ec2.DescribeSubnetsOutput, error) {
	out := &ec2.DescribeSubnetsOutput{}
	for _, s := range f.subnets {
		if len(in.SubnetIds) == 0 || slices.Contains(in.SubnetIds, *s.SubnetId) {
			out.Subnets = append(out.Subnets, s)
		}
	}
	return out, nil
}

func (f *fakeCloud) DescribeRouteTables(context.Context, *ec2.DescribeRouteTablesInput, ...func(*ec2.Options)) (*ec2.DescribeRouteTablesOutput, error) {
	return &ec2.DescribeRouteTablesOutput{RouteTables: f.tables}, nil
}

func (f *fakeCloud) DescribeInstanceTypes(_ context.Context, in *ec2.DescribeInstanceTypesInput, _ ...func(*ec2.Options)) (*ec2.DescribeInstanceTypesOutput, error) {
	return &ec2.DescribeInstanceTypesOutput{InstanceTypes: []ec2types.InstanceTypeInfo{{
		InstanceType:  in.InstanceTypes[0],
		ProcessorInfo: &ec2types.ProcessorInfo{SupportedArchitectures: []ec2types.ArchitectureType{ec2types.ArchitectureTypeI386, f.arch}},
	}}}, nil
}

func (f *fakeCloud) RunInstances(ctx context.Context, in *ec2.RunInstancesInput, _ ...func(*ec2.Options)) (*ec2.RunInstancesOutput, error) {
	f.launches = append(f.launches, in)
	if f.launch != nil {
		if err := f.launch(ctx, in); err != nil {
			return nil, err
		}
	}
	return &ec2.RunInstancesOutput{Instances: []ec2types.Instance{{InstanceId: aws.String("i-1")}}}, nil
}

func (f *fakeCloud) DescribeInstances(context.Context, *ec2.DescribeInstancesInput, ...func(*ec2.Options)) (*ec2.DescribeInstancesOutput, error) {
	inst := ec2types.Instance{InstanceId: aws.String("i-1"), StateReason: &ec2types.StateReason{Message: aws.String("because")}}
	if f.state != nil {
		var err error
		if inst.State, err = f.state(); err != nil {
			return nil, err
		}
	}
	return &ec2.DescribeInstancesOutput{Reservations: []ec2types.Reservation{{Instances: []ec2types.Instance{inst}}}}, nil
}

func (f *fakeCloud) TerminateInstances(ctx context.Context, in *ec2.TerminateInstancesInput, _ ...func(*ec2.Options)) (*ec2.TerminateInstancesOutput, error) {
	f.stopCalls++
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(f.stopErrs) > 0 {
		err := f.stopErrs[0]
		f.stopErrs = f.stopErrs[1:]
		return nil, err
	}
	f.terminated = append(f.terminated, in.InstanceIds...)
	return &ec2.TerminateInstancesOutput{}, nil
}

func (f *fakeCloud) DescribeInstanceInformation(context.Context, *ssm.DescribeInstanceInformationInput, ...func(*ssm.Options)) (*ssm.DescribeInstanceInformationOutput, error) {
	if f.online != nil && !f.online() {
		return &ssm.DescribeInstanceInformationOutput{}, nil
	}
	return &ssm.DescribeInstanceInformationOutput{InstanceInformationList: []ssmtypes.InstanceInformation{{
		InstanceId: aws.String("i-1"), PingStatus: ssmtypes.PingStatusOnline, AgentVersion: aws.String("3.3.40.0"),
	}}}, nil
}

func (f *fakeCloud) GetConnectionStatus(context.Context, *ssm.GetConnectionStatusInput, ...func(*ssm.Options)) (*ssm.GetConnectionStatusOutput, error) {
	status := ssmtypes.ConnectionStatusConnected
	if f.status != nil {
		status = f.status()
	}
	return &ssm.GetConnectionStatusOutput{Status: status}, nil
}

func (f *fakeCloud) GetServiceSetting(context.Context, *ssm.GetServiceSettingInput, ...func(*ssm.Options)) (*ssm.GetServiceSettingOutput, error) {
	if f.roleErr != nil {
		return nil, f.roleErr
	}
	setting := &ssmtypes.ServiceSetting{SettingValue: aws.String(f.role), Status: aws.String("Customized")}
	if f.role == "" {
		setting.Status = aws.String("Default")
	}
	return &ssm.GetServiceSettingOutput{ServiceSetting: setting}, nil
}

func testSubnet(id, zone string, free int32) ec2types.Subnet {
	return ec2types.Subnet{
		SubnetId: &id, AvailabilityZone: &zone, AvailableIpAddressCount: &free,
		VpcId: aws.String("vpc-1"), State: ec2types.SubnetStateAvailable,
	}
}

// testTable is the main route table unless there are subnets.
func testTable(r *ec2types.Route, subnets ...string) ec2types.RouteTable {
	table := ec2types.RouteTable{VpcId: aws.String("vpc-1"), Routes: []ec2types.Route{
		{DestinationCidrBlock: aws.String("10.0.0.0/16"), GatewayId: aws.String("local")},
	}}
	if r != nil {
		r.DestinationCidrBlock = aws.String("0.0.0.0/0")
		table.Routes = append(table.Routes, *r)
	}
	for _, id := range subnets {
		table.Associations = append(table.Associations, ec2types.RouteTableAssociation{SubnetId: &id})
	}
	if len(subnets) == 0 {
		table.Associations = []ec2types.RouteTableAssociation{{Main: aws.Bool(true)}}
	}
	return table
}

func newCloud() *fakeCloud {
	return &fakeCloud{
		subnets: []ec2types.Subnet{
			testSubnet("isolated", "a", 999), testSubnet("public", "a", 500),
			testSubnet("private-a", "a", 10), testSubnet("private-b", "b", 20), testSubnet("private-b2", "b", 15),
		},
		tables: []ec2types.RouteTable{
			testTable(&ec2types.Route{NatGatewayId: aws.String("nat-1")}),
			testTable(&ec2types.Route{GatewayId: aws.String("igw-1")}, "public"),
			testTable(nil, "isolated"),
		},
		role: "service-role/AWSSystemsManagerDefaultEC2InstanceManagementRole",
	}
}

func newLauncher(f *fakeCloud) *launcher {
	return &launcher{
		ec2: f, ssm: f, log: slog.New(slog.DiscardHandler), poll: 3 * time.Second,
		opts: ephemeralOptions{instanceType: "t4g.nano", lifetime: time.Hour},
	}
}

func (f *fakeCloud) launchedIn() (subnets []string) {
	for _, in := range f.launches {
		subnets = append(subnets, *in.NetworkInterfaces[0].SubnetId)
	}
	return subnets
}

func TestEphemeralLaunch(t *testing.T) {
	f := newCloud()
	l := newLauncher(f)
	l.opts.tags = map[string]string{"Owner": "me"}
	l.opts.lifetime = 90*time.Minute + time.Second
	id, stop, err := l.start(t.Context(), placement{vpc: "vpc-1", groups: []string{"sg-1"}})
	if err != nil || id != "i-1" || len(f.launches) != 1 {
		t.Fatalf("got %q, %v, %d launches", id, err, len(f.launches))
	}
	in := f.launches[0]
	script, _ := base64.StdEncoding.DecodeString(*in.UserData)
	if string(script) != "#!/bin/sh\nshutdown -P +91\n" || in.InstanceInitiatedShutdownBehavior != ec2types.ShutdownBehaviorTerminate {
		t.Errorf("instance does not terminate itself: %q, %s", script, in.InstanceInitiatedShutdownBehavior)
	}
	if *in.ImageId != "resolve:ssm:/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64" || in.InstanceType != "t4g.nano" {
		t.Errorf("got AMI %s, type %s", *in.ImageId, in.InstanceType)
	}
	if in.MetadataOptions.HttpTokens != ec2types.HttpTokensStateRequired || in.IamInstanceProfile != nil {
		t.Errorf("got metadata options %+v, profile %+v", in.MetadataOptions, in.IamInstanceProfile)
	}
	if n := in.NetworkInterfaces[0]; *n.SubnetId != "private-b" || *n.AssociatePublicIpAddress || !slices.Equal(n.Groups, []string{"sg-1"}) {
		t.Errorf("got subnet %s, public address %t, groups %v", *n.SubnetId, *n.AssociatePublicIpAddress, n.Groups)
	}
	for _, spec := range in.TagSpecifications {
		var tags []string
		for _, tag := range spec.Tags {
			tags = append(tags, *tag.Key+"="+*tag.Value)
		}
		if !slices.Equal(tags, []string{"Name=ssmproxy-ephemeral", "Owner=me"}) {
			t.Errorf("%s has tags %v", spec.ResourceType, tags)
		}
	}
	if len(in.TagSpecifications) != 3 || len(f.terminated) != 0 {
		t.Errorf("%d tagged resources, terminated %v", len(in.TagSpecifications), f.terminated)
	}
	stop()
	if !slices.Equal(f.terminated, []string{"i-1"}) {
		t.Errorf("terminated %v", f.terminated)
	}
}

func TestEphemeralImageAndProfile(t *testing.T) {
	for _, tc := range []struct {
		instanceType, image, profile string
		arch                         ec2types.ArchitectureType
		want                         string // suffix of the AMI, empty if there is none
	}{
		{"t3.nano", "", "ssm", "x86_64", "-x86_64"},
		{"m7g.medium", "", "arn:aws:iam::111122223333:instance-profile/ssm", "arm64", "-arm64"},
		{"mac2.metal", "", "ssm", "arm64_mac", ""},
		{"mac2.metal", "ami-1", "ssm", "arm64_mac", "ami-1"},
	} {
		f := newCloud()
		f.arch = tc.arch
		l := newLauncher(f)
		l.opts.instanceType, l.opts.image, l.opts.profile = tc.instanceType, tc.image, tc.profile
		_, err := l.launch(t.Context(), placement{vpc: "vpc-1"})
		if tc.want == "" {
			if err == nil || len(f.launches) != 0 {
				t.Errorf("%s: expected an error before launching, got %v", tc.instanceType, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", tc.instanceType, err)
			continue
		}
		in := f.launches[0]
		if !strings.HasSuffix(*in.ImageId, tc.want) {
			t.Errorf("%s: got AMI %s", tc.instanceType, *in.ImageId)
		}
		if p := in.IamInstanceProfile; aws.ToString(p.Arn)+aws.ToString(p.Name) != tc.profile || (p.Arn != nil) != strings.HasPrefix(tc.profile, "arn:") {
			t.Errorf("%s: got profile %+v", tc.instanceType, p)
		}
	}
}

func TestEphemeralRole(t *testing.T) {
	for name, tc := range map[string]struct {
		role string
		err  error
		ok   bool
	}{
		"enabled":     {"service-role/role", nil, true},
		"default":     {"", nil, false},
		"none":        {"$None", nil, false},
		"not found":   {"", &ssmtypes.ServiceSettingNotFound{}, false},
		"not allowed": {"", apiError("AccessDeniedException"), true}, // only a warning
	} {
		f := newCloud()
		f.role, f.roleErr = tc.role, tc.err
		_, err := newLauncher(f).launch(t.Context(), placement{vpc: "vpc-1"})
		if (err == nil) != tc.ok || (len(f.launches) == 1) != tc.ok {
			t.Errorf("%s: got %v, %d launches", name, err, len(f.launches))
		}
	}
}

func TestEphemeralSubnets(t *testing.T) {
	fail := func(codes map[string]string) func(context.Context, *ec2.RunInstancesInput) error {
		return func(_ context.Context, in *ec2.RunInstancesInput) error {
			if code := codes[*in.NetworkInterfaces[0].SubnetId]; code != "" {
				return apiError(code)
			}
			return nil
		}
	}
	const full = "InsufficientFreeAddressesInSubnet"
	for name, tc := range map[string]struct {
		place  placement
		launch map[string]string
		want   []string // subnets that were tried, the last one successfully unless err is set
		public bool
		err    string
	}{
		"zone without the type":        {placement{vpc: "vpc-1"}, map[string]string{"private-b": "Unsupported"}, []string{"private-b", "private-a"}, false, ""},
		"zone without capacity":        {placement{vpc: "vpc-1"}, map[string]string{"private-b": "InsufficientInstanceCapacity"}, []string{"private-b", "private-a"}, false, ""},
		"full subnet":                  {placement{vpc: "vpc-1"}, map[string]string{"private-b": full}, []string{"private-b", "private-b2"}, false, ""},
		"public is a fallback":         {placement{vpc: "vpc-1"}, map[string]string{"private-b": "Unsupported", "private-a": full}, []string{"private-b", "private-a", "public"}, true, ""},
		"isolated is never tried":      {placement{vpc: "vpc-1"}, map[string]string{"private-b": "Unsupported", "private-a": "Unsupported"}, []string{"private-b", "private-a"}, false, "Unsupported"},
		"isolated but specified":       {placement{subnets: []string{"isolated"}}, nil, []string{"isolated"}, false, ""},
		"public but specified":         {placement{subnets: []string{"public"}}, nil, []string{"public"}, true, ""},
		"other errors are not retried": {placement{vpc: "vpc-1"}, map[string]string{"private-b": "UnauthorizedOperation"}, []string{"private-b"}, false, "UnauthorizedOperation"},
		"no such subnet":               {placement{subnets: []string{"missing"}}, nil, nil, false, "no suitable subnet"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCloud()
			f.launch = fail(tc.launch)
			_, err := newLauncher(f).launch(t.Context(), tc.place)
			if (err == nil) != (tc.err == "") || err != nil && !strings.Contains(err.Error(), tc.err) {
				t.Errorf("got error %v, want %q", err, tc.err)
			}
			if got := f.launchedIn(); !slices.Equal(got, tc.want) {
				t.Fatalf("tried %v, want %v", got, tc.want)
			}
			if len(f.launches) > 0 {
				if got := *f.launches[len(f.launches)-1].NetworkInterfaces[0].AssociatePublicIpAddress; got != tc.public {
					t.Errorf("public address: %t", got)
				}
			}
		})
	}

	t.Run("only isolated", func(t *testing.T) { // which may have VPC endpoints
		f := newCloud()
		f.tables = []ec2types.RouteTable{testTable(&ec2types.Route{NatGatewayId: aws.String("nat-1"), State: ec2types.RouteStateBlackhole})}
		if _, err := newLauncher(f).launch(t.Context(), placement{vpc: "vpc-1"}); err != nil || !slices.Equal(f.launchedIn(), []string{"isolated"}) {
			t.Errorf("tried %v, %v", f.launchedIn(), err)
		}
	})
	t.Run("unsuitable", func(t *testing.T) {
		f := newCloud()
		f.subnets = f.subnets[:3]
		f.subnets[0].Ipv6Native = aws.Bool(true)
		f.subnets[1].OutpostArn = aws.String("arn:aws:outposts:1")
		f.subnets[2].State = ec2types.SubnetStatePending
		if _, err := newLauncher(f).launch(t.Context(), placement{vpc: "vpc-1"}); err == nil || len(f.launches) != 0 {
			t.Errorf("got %v, tried %v", err, f.launchedIn())
		}
	})
}

func TestEphemeralWait(t *testing.T) {
	// Everything is only visible after a while, one after the other.
	synctest.Test(t, func(t *testing.T) {
		f := newCloud()
		begin := time.Now()
		f.state = func() (*ec2types.InstanceState, error) {
			if time.Since(begin) < 10*time.Second {
				return nil, apiError("InvalidInstanceID.NotFound")
			}
			return &ec2types.InstanceState{Name: ec2types.InstanceStateNameRunning}, nil
		}
		f.online = func() bool { return time.Since(begin) >= 20*time.Second }
		f.status = func() ssmtypes.ConnectionStatus {
			if time.Since(begin) < 30*time.Second {
				return ssmtypes.ConnectionStatusNotConnected
			}
			return ssmtypes.ConnectionStatusConnected
		}
		id, _, err := newLauncher(f).start(t.Context(), placement{vpc: "vpc-1"})
		if took := time.Since(begin); err != nil || id != "i-1" || took < 30*time.Second || took > 35*time.Second {
			t.Errorf("got %q, %v after %s", id, err, took)
		}
		if len(f.terminated) != 0 {
			t.Errorf("terminated %v", f.terminated)
		}
	})
}

// An instance that was launched must be terminated if it can't be used.
func TestEphemeralStartFailure(t *testing.T) {
	offline := func() bool { return false }
	for name, tc := range map[string]struct {
		change func(*fakeCloud, context.CancelFunc)
		want   string
	}{
		"never online": {func(f *fakeCloud, _ context.CancelFunc) { f.online = offline }, "not online in SSM after 5m0s"},
		"stopped by itself": {func(f *fakeCloud, _ context.CancelFunc) {
			f.state = func() (*ec2types.InstanceState, error) {
				return &ec2types.InstanceState{Name: ec2types.InstanceStateNameTerminated}, nil
			}
		}, "is terminated: because"},
		"lookup failed": {func(f *fakeCloud, _ context.CancelFunc) {
			f.state = func() (*ec2types.InstanceState, error) { return nil, apiError("UnauthorizedOperation") }
		}, "UnauthorizedOperation"},
		"interrupted while waiting": {func(f *fakeCloud, cancel context.CancelFunc) {
			f.online = offline
			time.AfterFunc(time.Minute, cancel)
		}, "context canceled"},
		"interrupted while launching": {func(f *fakeCloud, cancel context.CancelFunc) {
			f.launch = func(ctx context.Context, _ *ec2.RunInstancesInput) error {
				cancel()
				return ctx.Err() // must not be affected
			}
			f.online = offline
		}, "context canceled"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				f := newCloud()
				tc.change(f, cancel)
				_, stop, err := newLauncher(f).start(ctx, placement{vpc: "vpc-1"})
				if err == nil || !strings.Contains(err.Error(), tc.want) || stop != nil {
					t.Errorf("got %v, want %q", err, tc.want)
				}
				if !slices.Equal(f.terminated, []string{"i-1"}) {
					t.Errorf("terminated %v", f.terminated)
				}
			})
		})
	}
}

func TestEphemeralTerminate(t *testing.T) {
	notFound := apiError("InvalidInstanceID.NotFound")
	for name, tc := range map[string]struct {
		age   time.Duration
		errs  []error
		calls int
		done  bool
	}{
		"success":         {0, nil, 1, true},
		"not visible yet": {0, []error{notFound, notFound}, 3, true},
		"already gone":    {time.Hour, []error{notFound, notFound}, 1, false},
		"other error":     {0, []error{errors.New("expired")}, 1, false},
		"never visible":   {0, slices.Repeat([]error{notFound}, 100), 10, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newCloud()
				f.stopErrs = tc.errs
				newLauncher(f).terminate("i-1", time.Now().Add(-tc.age))
				if (len(f.terminated) == 1) != tc.done || f.stopCalls < tc.calls || f.stopCalls > tc.calls+1 {
					t.Errorf("%d calls, terminated %v", f.stopCalls, f.terminated)
				}
			})
		})
	}
}

func TestEphemeralGone(t *testing.T) {
	gone := &ssmtypes.TargetNotConnected{}
	s := &selector{current: "i-1", ephemeral: true}
	_, err := s.forward(t.Context(), func(context.Context, string) (forwarder, error) { return nil, gone })
	if !errors.Is(err, gone) || !strings.Contains(err.Error(), "restart ssmproxy") {
		t.Errorf("got %v", err)
	}
}
