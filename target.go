package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/smithy-go"
)

// minAgentVersion is the first that can forward to other hosts.
var minAgentVersion = []int{3, 1, 1374, 0}

// ssmBatch is how many instances are looked up in SSM at once, which is the
// largest page it returns.
const ssmBatch = 50

var (
	resourceID = regexp.MustCompile(`^(i|vpc|subnet|sg)-(?:[0-9a-f]{8}|[0-9a-f]{17})$`)
	hybridID   = regexp.MustCompile(`^mi-[0-9a-f]{17}$`)
)

// parseTargets parses the targets on the command line. They are either the ID of
// a single SSM target, which is returned as is, or select EC2 instances. Those
// become filters, of which AWS requires all to match, but only one of the values
// of each.
func parseTargets(args []string) (id string, filters []ec2types.Filter, err error) {
	if len(args) == 1 {
		m := resourceID.FindStringSubmatch(args[0])
		if m != nil && m[1] == "i" || isOpaqueTarget(args[0]) {
			return args[0], nil, nil
		}
	}
	for _, arg := range args {
		if isOpaqueTarget(arg) {
			return "", nil, fmt.Errorf("target %q can't be combined with others", arg)
		}
		name, value, err := parseFilter(arg)
		if err != nil {
			return "", nil, err
		}
		i := slices.IndexFunc(filters, func(f ec2types.Filter) bool { return *f.Name == name })
		if i < 0 {
			i = len(filters)
			filters = append(filters, ec2types.Filter{Name: &name})
		}
		filters[i].Values = append(filters[i].Values, value)
	}
	if len(filters) == 0 {
		return "", nil, errors.New("no target")
	}
	return "", filters, nil
}

// isOpaqueTarget reports whether s is a target that is unknown to EC2: a
// hybrid-activated node or an ECS container.
func isOpaqueTarget(s string) bool {
	return hybridID.MatchString(s) || strings.HasPrefix(s, "ecs:")
}

func parseFilter(s string) (name, value string, err error) {
	if name, value, ok := strings.Cut(s, "="); ok {
		if name == "" || value == "" {
			return "", "", fmt.Errorf("invalid target %q, want filter=value", s)
		}
		if name == "instance-state-name" {
			return "", "", fmt.Errorf("invalid target %q, only running instances can be used", s)
		}
		return name, value, nil
	}
	if s == "" {
		return "", "", errors.New("empty target")
	}
	if m := resourceID.FindStringSubmatch(s); m != nil {
		return map[string]string{
			"i":      "instance-id",
			"vpc":    "vpc-id",
			"subnet": "subnet-id",
			"sg":     "instance.group-id",
		}[m[1]], s, nil
	}
	if addr, err := netip.ParseAddr(s); err == nil && addr.Is4() {
		return "private-ip-address", s, nil
	}
	return "tag:Name", s, nil
}

func formatFilters(filters []ec2types.Filter) string {
	var s []string
	for _, f := range filters {
		s = append(s, *f.Name+"="+strings.Join(f.Values, ","))
	}
	return strings.Join(s, " ")
}

// selector chooses the instance that sessions are started on. It keeps to its
// choice until that instance can't be reached, so that all destinations are
// reached from the same one. It is not safe for concurrent use.
type selector struct {
	ec2     ec2.DescribeInstancesAPIClient
	ssm     ssm.DescribeInstanceInformationAPIClient
	filters []ec2types.Filter // nil if current is fixed
	log     *slog.Logger

	current string
	failed  map[string]time.Time // when instances were last found unreachable
}

// forward calls start with the target, and with another if that can't be
// reached, for example because the instance was terminated.
func (s *selector) forward(ctx context.Context, start func(ctx context.Context, target string) (forwarder, error)) (forwarder, error) {
	if s.filters == nil {
		return start(ctx, s.current)
	}
	var tried []string
	var startErr error
	for {
		id, err := s.target(ctx)
		if err != nil {
			return nil, errors.Join(startErr, err)
		}
		if slices.Contains(tried, id) {
			return nil, startErr
		}
		fwd, err := start(ctx, id)
		if err == nil {
			return fwd, nil
		}
		startErr = fmt.Errorf("instance %s: %w", id, err)
		if !unreachable(err) {
			return nil, startErr
		}
		s.log.Warn("the instance can't be reached", "instance", id, "error", err)
		tried = append(tried, id)
		if s.failed == nil {
			s.failed = map[string]time.Time{}
		}
		s.failed[id] = time.Now()
		s.current = ""
		if ctx.Err() != nil {
			return nil, startErr // the next session uses another instance
		}
	}
}

// unreachable reports whether err, of starting a session, is due to the instance.
// Others, such as missing permissions, are for the user to solve.
func unreachable(err error) bool {
	if e := (*ssmtypes.TargetNotConnected)(nil); errors.As(err, &e) {
		return true
	}
	// If AWS did not respond, the instance was not even involved.
	if e := (*smithy.OperationError)(nil); errors.As(err, &e) {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// target returns the current instance, after choosing one if there is none.
func (s *selector) target(ctx context.Context) (string, error) {
	if s.current != "" {
		return s.current, nil
	}
	instances, err := s.running(ctx)
	if err != nil {
		return "", err
	}
	if len(instances) == 0 {
		return "", fmt.Errorf("no running instance matches %s", formatFilters(s.filters))
	}
	slices.SortFunc(instances, s.compare)
	for batch := range slices.Chunk(instances, ssmBatch) {
		usable, err := s.usable(ctx, batch)
		if err != nil {
			return "", err
		}
		i := slices.IndexFunc(batch, func(i ec2types.Instance) bool { return usable[aws.ToString(i.InstanceId)] })
		if i < 0 {
			continue
		}
		s.current = aws.ToString(batch[i].InstanceId)
		attrs := []any{"instance", s.current, "name", nameTag(batch[i]), "vpc", aws.ToString(batch[i].VpcId)}
		if p := batch[i].Placement; p != nil {
			attrs = append(attrs, "zone", aws.ToString(p.AvailabilityZone))
		}
		s.log.Info("selected instance", append(attrs, "matching", len(instances))...)
		return s.current, nil
	}
	return "", fmt.Errorf("none of the %d running instances that match %s is online in SSM with agent version 3.1.1374.0 or later",
		len(instances), formatFilters(s.filters))
}

// compare orders instances by preference. It is deterministic because instances
// may differ in what they can reach.
func (s *selector) compare(a, b ec2types.Instance) int {
	spot := func(i ec2types.Instance) int {
		if i.InstanceLifecycle == ec2types.InstanceLifecycleTypeSpot {
			return 1
		}
		return 0
	}
	idA, idB := aws.ToString(a.InstanceId), aws.ToString(b.InstanceId)
	return cmp.Or(
		s.failed[idA].Compare(s.failed[idB]), // the zero time if it never failed
		cmp.Compare(spot(a), spot(b)),
		aws.ToTime(a.LaunchTime).Compare(aws.ToTime(b.LaunchTime)),
		cmp.Compare(idA, idB),
	)
}

// running returns the running instances that match the filters.
func (s *selector) running(ctx context.Context) ([]ec2types.Instance, error) {
	state := ec2types.Filter{Name: aws.String("instance-state-name"), Values: []string{"running"}}
	pages := ec2.NewDescribeInstancesPaginator(s.ec2, &ec2.DescribeInstancesInput{
		Filters:    append(slices.Clone(s.filters), state),
		MaxResults: aws.Int32(1000),
	})
	var instances []ec2types.Instance
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("looking up instances: %w", err)
		}
		for _, r := range page.Reservations {
			instances = append(instances, r.Instances...)
		}
	}
	return instances, nil
}

// usable returns which of at most ssmBatch instances can be used through SSM.
func (s *selector) usable(ctx context.Context, instances []ec2types.Instance) (map[string]bool, error) {
	var ids []string
	for _, i := range instances {
		ids = append(ids, aws.ToString(i.InstanceId))
	}
	pages := ssm.NewDescribeInstanceInformationPaginator(s.ssm, &ssm.DescribeInstanceInformationInput{
		Filters:    []ssmtypes.InstanceInformationStringFilter{{Key: aws.String("InstanceIds"), Values: ids}},
		MaxResults: aws.Int32(ssmBatch),
	})
	usable := map[string]bool{}
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("looking up instances in SSM: %w", err)
		}
		for _, info := range page.InstanceInformationList {
			if info.PingStatus == ssmtypes.PingStatusOnline && supportedAgent(aws.ToString(info.AgentVersion)) {
				usable[aws.ToString(info.InstanceId)] = true
			}
		}
	}
	return usable, nil
}

func supportedAgent(version string) bool {
	var parsed []int
	for part := range strings.SplitSeq(version, ".") {
		n, err := strconv.Atoi(part)
		if err != nil {
			return false
		}
		parsed = append(parsed, n)
	}
	return slices.Compare(parsed, minAgentVersion) >= 0
}

func nameTag(i ec2types.Instance) string {
	for _, tag := range i.Tags {
		if aws.ToString(tag.Key) == "Name" {
			return aws.ToString(tag.Value)
		}
	}
	return ""
}
