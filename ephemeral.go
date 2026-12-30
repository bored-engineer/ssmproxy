package main

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/smithy-go"
)

const (
	// defaultInstanceType is the cheapest with an ARM processor. It has the
	// least memory that Amazon Linux 2023 supports.
	defaultInstanceType = ec2types.InstanceTypeT4gNano
	// defaultImage is completed by an architecture. EC2 looks up the AMI.
	defaultImage = "resolve:ssm:/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-"
	// defaultHostRole is the setting with the role of instances that have no
	// instance profile.
	defaultHostRole = "/ssm/managed-instance/default-ec2-instance-management-role"

	defaultLifetime = 12 * time.Hour
	// minLifetime leaves time to boot.
	minLifetime = 5 * time.Minute

	// launchTimeout bounds the request to launch an instance.
	launchTimeout = time.Minute
	// onlineTimeout bounds how long an instance may take to be usable.
	onlineTimeout = 5 * time.Minute
	// terminateTimeout bounds terminating the instance on exit.
	terminateTimeout = 30 * time.Second
)

// ephemeralOptions configure the instance launched by --ephemeral.
type ephemeralOptions struct {
	instanceType string
	image        string // empty selects Amazon Linux
	profile      string // name or ARN, empty relies on defaultHostRole
	tags         map[string]string
	lifetime     time.Duration
}

// parseTag parses the argument of --ephemeral-tag.
func parseTag(s string) (key, value string, err error) {
	key, value, ok := strings.Cut(s, "=")
	if !ok || key == "" {
		return "", "", fmt.Errorf("want key=value, not %q", s)
	}
	return key, value, nil
}

// placement is where to launch an instance.
type placement struct {
	vpc     string   // optional if there are subnets
	subnets []string // any of them
	groups  []string // all of them, empty selects the default of the VPC
}

// parsePlacement parses the targets on the command line for --ephemeral.
func parsePlacement(args []string) (placement, error) {
	var p placement
	for _, arg := range args {
		var kind string
		if m := resourceID.FindStringSubmatch(arg); m != nil {
			kind = m[1]
		}
		switch kind {
		case "vpc":
			if p.vpc != "" && p.vpc != arg {
				return placement{}, errors.New("--ephemeral needs a single VPC")
			}
			p.vpc = arg
		case "subnet":
			p.subnets = append(p.subnets, arg)
		case "sg":
			p.groups = append(p.groups, arg)
		default:
			return placement{}, fmt.Errorf("invalid target %q, --ephemeral needs the IDs of a VPC or subnets, and optionally of security groups", arg)
		}
	}
	if p.vpc == "" && len(p.subnets) == 0 {
		return placement{}, errors.New("--ephemeral needs the ID of a VPC or subnet")
	}
	return p, nil
}

type ephemeralEC2 interface {
	ec2.DescribeInstancesAPIClient
	DescribeInstanceTypes(context.Context, *ec2.DescribeInstanceTypesInput, ...func(*ec2.Options)) (*ec2.DescribeInstanceTypesOutput, error)
	DescribeRouteTables(context.Context, *ec2.DescribeRouteTablesInput, ...func(*ec2.Options)) (*ec2.DescribeRouteTablesOutput, error)
	DescribeSubnets(context.Context, *ec2.DescribeSubnetsInput, ...func(*ec2.Options)) (*ec2.DescribeSubnetsOutput, error)
	RunInstances(context.Context, *ec2.RunInstancesInput, ...func(*ec2.Options)) (*ec2.RunInstancesOutput, error)
	TerminateInstances(context.Context, *ec2.TerminateInstancesInput, ...func(*ec2.Options)) (*ec2.TerminateInstancesOutput, error)
}

type ephemeralSSM interface {
	ssm.DescribeInstanceInformationAPIClient
	GetConnectionStatus(context.Context, *ssm.GetConnectionStatusInput, ...func(*ssm.Options)) (*ssm.GetConnectionStatusOutput, error)
	GetServiceSetting(context.Context, *ssm.GetServiceSettingInput, ...func(*ssm.Options)) (*ssm.GetServiceSettingOutput, error)
}

// launcher launches an instance that only exists for this process.
//
// It is terminated on exit. In case that is not possible, for example because
// the process was killed or its credentials have expired, the instance also
// shuts down after its lifetime, which terminates it.
type launcher struct {
	ec2  ephemeralEC2
	ssm  ephemeralSSM
	opts ephemeralOptions
	log  *slog.Logger
	poll time.Duration // between checks of the instance
}

// start launches an instance and waits until sessions can be started on it.
// Unless it fails, stop must be called to terminate the instance.
func (l *launcher) start(ctx context.Context, p placement) (id string, stop func(), err error) {
	begin := time.Now()
	id, err = l.launch(ctx, p)
	if err != nil {
		return "", nil, err
	}
	stop = func() { l.terminate(id, begin) }
	if err := l.wait(ctx, id); err != nil {
		stop()
		return "", nil, err
	}
	l.log.Info("instance is online", "instance", id, "took", time.Since(begin).Round(time.Second))
	return id, stop, nil
}

func (l *launcher) launch(ctx context.Context, p placement) (string, error) {
	if err := l.checkRole(ctx); err != nil {
		return "", err
	}
	image, err := l.image(ctx)
	if err != nil {
		return "", err
	}
	subnets, err := l.subnets(ctx, p)
	if err != nil {
		return "", err
	}
	var launchErr error
	unsuitable := map[string]bool{} // availability zones
	for _, s := range subnets {
		if unsuitable[s.zone] {
			continue
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		id, err := l.runInstance(ctx, l.input(image, s, p.groups))
		if err == nil {
			l.log.Info("launched instance", "instance", id, "type", l.opts.instanceType,
				"subnet", s.id, "zone", s.zone, "public_ip", s.route == routePublic, "lifetime", l.opts.lifetime)
			return id, nil
		}
		launchErr = fmt.Errorf("launching an instance in %s: %w", s.id, err)
		switch errorCode(err) {
		case "Unsupported", "InsufficientInstanceCapacity":
			unsuitable[s.zone] = true
		case "InsufficientFreeAddressesInSubnet":
		default:
			return "", launchErr
		}
		l.log.Warn("can't launch the instance here", "subnet", s.id, "zone", s.zone, "error", err)
	}
	return "", launchErr
}

// checkRole fails if the instance would have no permission to use SSM, which
// would otherwise only show as it never coming online.
func (l *launcher) checkRole(ctx context.Context) error {
	if l.opts.profile != "" {
		return nil
	}
	out, err := l.ssm.GetServiceSetting(ctx, &ssm.GetServiceSettingInput{SettingId: aws.String(defaultHostRole)})
	if e := (*ssmtypes.ServiceSettingNotFound)(nil); err != nil && !errors.As(err, &e) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		l.log.Warn("can't check if instances may use SSM without an instance profile", "error", err)
		return nil
	}
	// The default is to have no role.
	if err == nil && out.ServiceSetting != nil {
		value := aws.ToString(out.ServiceSetting.SettingValue)
		if value != "" && !strings.HasPrefix(value, "$") && aws.ToString(out.ServiceSetting.Status) != "Default" {
			return nil
		}
	}
	return errors.New("the instance would have no permission to use SSM: set --ephemeral-instance-profile to an instance profile" +
		" with the policy AmazonSSMManagedInstanceCore, or enable Default Host Management Configuration in this region")
}

// image returns the AMI to launch, by default for the instance type.
func (l *launcher) image(ctx context.Context) (string, error) {
	if l.opts.image != "" {
		return l.opts.image, nil
	}
	instanceType := ec2types.InstanceType(l.opts.instanceType)
	if instanceType == defaultInstanceType {
		return defaultImage + "arm64", nil
	}
	out, err := l.ec2.DescribeInstanceTypes(ctx, &ec2.DescribeInstanceTypesInput{InstanceTypes: []ec2types.InstanceType{instanceType}})
	if err != nil {
		return "", fmt.Errorf("looking up the instance type: %w", err)
	}
	for _, info := range out.InstanceTypes {
		if info.ProcessorInfo == nil {
			continue
		}
		for _, arch := range []ec2types.ArchitectureType{ec2types.ArchitectureTypeArm64, ec2types.ArchitectureTypeX8664} {
			if slices.Contains(info.ProcessorInfo.SupportedArchitectures, arch) {
				return defaultImage + string(arch), nil
			}
		}
	}
	return "", fmt.Errorf("there is no default AMI for instance type %s, use --ephemeral-ami", instanceType)
}

// route is how a subnet reaches the internet, and thereby SSM, in order of
// preference.
type route int

const (
	routePrivate  route = iota // such as by a NAT gateway
	routePublic                // by an internet gateway, which needs a public address
	routeIsolated              // not at all, SSM may have VPC endpoints
)

type subnet struct {
	id, zone string
	route    route
	free     int32 // addresses
}

// subnets returns where to launch the instance, in order of preference.
func (l *launcher) subnets(ctx context.Context, p placement) ([]subnet, error) {
	in := &ec2.DescribeSubnetsInput{SubnetIds: p.subnets}
	if p.vpc != "" {
		in.Filters = []ec2types.Filter{{Name: aws.String("vpc-id"), Values: []string{p.vpc}}}
	}
	var found []ec2types.Subnet
	vpcs := map[string]bool{}
	for pages := ec2.NewDescribeSubnetsPaginator(l.ec2, in); pages.HasMorePages(); {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("looking up subnets: %w", err)
		}
		for _, s := range page.Subnets {
			// The default AMI and SSM need IPv4. Outposts have few types.
			if s.State != ec2types.SubnetStateAvailable || aws.ToBool(s.Ipv6Native) || aws.ToString(s.OutpostArn) != "" {
				continue
			}
			found = append(found, s)
			vpcs[aws.ToString(s.VpcId)] = true
		}
	}
	if len(found) == 0 {
		return nil, errors.New("there is no suitable subnet to launch an instance in")
	}
	routes, err := l.routes(ctx, slices.Sorted(maps.Keys(vpcs)))
	if err != nil {
		return nil, err
	}
	var subnets []subnet
	for _, s := range found {
		id := aws.ToString(s.SubnetId)
		r, ok := routes[id]
		if !ok {
			r, ok = routes[aws.ToString(s.VpcId)] // the main route table
		}
		if !ok {
			r = routeIsolated
		}
		subnets = append(subnets, subnet{id, aws.ToString(s.AvailabilityZone), r, aws.ToInt32(s.AvailableIpAddressCount)})
	}
	slices.SortFunc(subnets, func(a, b subnet) int {
		return cmp.Or(cmp.Compare(a.route, b.route), cmp.Compare(b.free, a.free), cmp.Compare(a.id, b.id))
	})
	if len(p.subnets) == 0 && subnets[0].route != routeIsolated {
		subnets = slices.DeleteFunc(subnets, func(s subnet) bool { return s.route == routeIsolated })
	}
	return subnets, nil
}

// routes returns the routes of subnets that have a route table, and of the main
// route tables by the ID of their VPC.
func (l *launcher) routes(ctx context.Context, vpcs []string) (map[string]route, error) {
	routes := map[string]route{}
	for pages := ec2.NewDescribeRouteTablesPaginator(l.ec2, &ec2.DescribeRouteTablesInput{
		Filters: []ec2types.Filter{{Name: aws.String("vpc-id"), Values: vpcs}},
	}); pages.HasMorePages(); {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("looking up route tables: %w", err)
		}
		for _, table := range page.RouteTables {
			r := defaultRoute(table)
			for _, a := range table.Associations {
				if id := aws.ToString(a.SubnetId); id != "" {
					routes[id] = r
				} else if aws.ToBool(a.Main) {
					routes[aws.ToString(table.VpcId)] = r
				}
			}
		}
	}
	return routes, nil
}

func defaultRoute(table ec2types.RouteTable) route {
	for _, r := range table.Routes {
		if aws.ToString(r.DestinationCidrBlock) != "0.0.0.0/0" || r.State == ec2types.RouteStateBlackhole {
			continue
		}
		if strings.HasPrefix(aws.ToString(r.GatewayId), "igw-") {
			return routePublic
		}
		return routePrivate
	}
	return routeIsolated
}

func (l *launcher) input(image string, s subnet, groups []string) *ec2.RunInstancesInput {
	tags := map[string]string{"Name": "ssmproxy-ephemeral"}
	maps.Copy(tags, l.opts.tags)
	var list []ec2types.Tag
	for _, key := range slices.Sorted(maps.Keys(tags)) {
		list = append(list, ec2types.Tag{Key: aws.String(key), Value: aws.String(tags[key])})
	}
	var specs []ec2types.TagSpecification
	for _, r := range []ec2types.ResourceType{ec2types.ResourceTypeInstance, ec2types.ResourceTypeVolume, ec2types.ResourceTypeNetworkInterface} {
		specs = append(specs, ec2types.TagSpecification{ResourceType: r, Tags: list})
	}
	in := &ec2.RunInstancesInput{
		ImageId:      aws.String(image),
		InstanceType: ec2types.InstanceType(l.opts.instanceType),
		MinCount:     aws.Int32(1),
		MaxCount:     aws.Int32(1),
		// Together these terminate the instance after its lifetime.
		InstanceInitiatedShutdownBehavior: ec2types.ShutdownBehaviorTerminate,
		UserData:                          aws.String(base64.StdEncoding.EncodeToString([]byte(userData(l.opts.lifetime)))),
		MetadataOptions: &ec2types.InstanceMetadataOptionsRequest{
			HttpEndpoint: ec2types.InstanceMetadataEndpointStateEnabled,
			HttpTokens:   ec2types.HttpTokensStateRequired, // also by defaultHostRole
		},
		NetworkInterfaces: []ec2types.InstanceNetworkInterfaceSpecification{{
			DeviceIndex:              aws.Int32(0),
			SubnetId:                 aws.String(s.id),
			Groups:                   groups,
			AssociatePublicIpAddress: aws.Bool(s.route == routePublic),
			DeleteOnTermination:      aws.Bool(true),
		}},
		TagSpecifications: specs,
	}
	if strings.HasPrefix(l.opts.profile, "arn:") {
		in.IamInstanceProfile = &ec2types.IamInstanceProfileSpecification{Arn: aws.String(l.opts.profile)}
	} else if l.opts.profile != "" {
		in.IamInstanceProfile = &ec2types.IamInstanceProfileSpecification{Name: aws.String(l.opts.profile)}
	}
	return in
}

// userData is run by cloud-init when the instance boots.
func userData(lifetime time.Duration) string {
	minutes := (lifetime + time.Minute - 1) / time.Minute
	return fmt.Sprintf("#!/bin/sh\nshutdown -P +%d\n", minutes)
}

// runInstance is not interrupted by ctx, as the instance may exist by then but
// its ID, which is needed to terminate it, would be lost.
func (l *launcher) runInstance(ctx context.Context, in *ec2.RunInstancesInput) (string, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), launchTimeout)
	defer cancel()
	out, err := l.ec2.RunInstances(ctx, in)
	if err != nil {
		return "", err
	}
	if len(out.Instances) != 1 {
		return "", fmt.Errorf("got %d instances", len(out.Instances))
	}
	return aws.ToString(out.Instances[0].InstanceId), nil
}

// wait returns once sessions can be started on the instance.
func (l *launcher) wait(ctx context.Context, id string) error {
	l.log.Info("waiting for the instance to be online in SSM", "instance", id)
	waitCtx, cancel := context.WithTimeout(ctx, onlineTimeout)
	defer cancel()
	for {
		online, err := l.online(waitCtx, id)
		if online {
			return nil
		}
		if err == nil {
			select {
			case <-time.After(l.poll):
				continue
			case <-waitCtx.Done():
			}
		}
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case waitCtx.Err() != nil:
			return fmt.Errorf("instance %s is not online in SSM after %s: check that its subnet and security groups allow HTTPS to SSM,"+
				" its role has the policy AmazonSSMManagedInstanceCore, and its AMI has SSM agent 3.1.1374.0 or later", id, onlineTimeout)
		}
		return err
	}
}

// online reports whether sessions can be started on the instance. It returns an
// error if that is not going to change.
func (l *launcher) online(ctx context.Context, id string) (bool, error) {
	out, err := l.ec2.DescribeInstances(ctx, &ec2.DescribeInstancesInput{InstanceIds: []string{id}})
	if errorCode(err) == "InvalidInstanceID.NotFound" {
		return false, nil // the launch is not visible everywhere yet
	} else if err != nil {
		return false, fmt.Errorf("looking up instance %s: %w", id, err)
	}
	for _, r := range out.Reservations {
		for _, inst := range r.Instances {
			if inst.State == nil || inst.State.Name == ec2types.InstanceStateNamePending || inst.State.Name == ec2types.InstanceStateNameRunning {
				continue
			}
			reason := "unknown reason"
			if inst.StateReason != nil {
				reason = aws.ToString(inst.StateReason.Message)
			}
			return false, fmt.Errorf("instance %s is %s: %s", id, inst.State.Name, reason)
		}
	}
	usable, err := (&selector{ssm: l.ssm}).usable(ctx, []ec2types.Instance{{InstanceId: &id}})
	if e := (*ssmtypes.InvalidInstanceId)(nil); errors.As(err, &e) {
		return false, nil // not registered yet
	} else if err != nil || !usable[id] {
		return false, err
	}
	// Instances are listed before they accept sessions.
	status, err := l.ssm.GetConnectionStatus(ctx, &ssm.GetConnectionStatusInput{Target: &id})
	if err != nil {
		return false, fmt.Errorf("looking up the connection of instance %s: %w", id, err)
	}
	return status.Status == ssmtypes.ConnectionStatusConnected, nil
}

// terminate does not depend on the context of the caller, which is usually done.
func (l *launcher) terminate(id string, launched time.Time) {
	l.log.Info("terminating instance", "instance", id)
	ctx, cancel := context.WithTimeout(context.Background(), terminateTimeout)
	defer cancel()
	for {
		_, err := l.ec2.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: []string{id}})
		if err == nil {
			return
		}
		// A recent launch may not be visible everywhere yet.
		if errorCode(err) == "InvalidInstanceID.NotFound" {
			if time.Since(launched) >= time.Minute {
				return // it already terminated itself
			}
			select {
			case <-time.After(l.poll):
				continue
			case <-ctx.Done():
			}
		}
		l.log.Error("the instance could not be terminated, it will terminate itself", "instance", id,
			"at", launched.Add(l.opts.lifetime).Format(time.RFC3339), "error", err)
		return
	}
}

// errorCode returns the code of an error of AWS, or an empty string.
func errorCode(err error) string {
	if e := smithy.APIError(nil); errors.As(err, &e) {
		return e.ErrorCode()
	}
	return ""
}
