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

// attemptTimeout bounds a single instance StartSession attempt when failover is
// enabled, so a hung instance fails over before startTimeout expires.
var attemptTimeout = 15 * time.Second

var (
	resourceID = regexp.MustCompile(`^(i|vpc|subnet|sg)-(?:[0-9a-f]{8}|[0-9a-f]{17})$`)
	hybridID   = regexp.MustCompile(`^mi-[0-9a-f]{17}$`)
)

// parseTargets parses the targets on the command line. They are either the ID of
// a single SSM target, which is returned as is, or select EC2 instances. Those
// become filters, of which AWS requires all to match, but only one of the values
// of each.
func parseTargets(args []string) (id string, filters []ec2types.Filter, err error) {
	for _, arg := range args {
		if arg == "ecs:" {
			return "", nil, fmt.Errorf("invalid target %q", arg)
		}
	}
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

	ephemeral bool // current was launched by this process

	current         string
	hasAlternatives bool
	failedSeq       uint64
	failed          map[string]uint64 // monotonic order in which instances were last found unreachable
}

func (s *selector) markFailed(id string) {
	if s.failed == nil {
		s.failed = map[string]uint64{}
	}
	s.failedSeq++
	s.failed[id] = s.failedSeq
	s.current = ""
}

// forward calls start with the target, and with another if that can't be
// reached, for example because the instance was terminated.
func (s *selector) forward(ctx context.Context, start func(ctx context.Context, target string) (forwarder, error)) (forwarder, error) {
	if s.filters == nil {
		fwd, err := start(ctx, s.current)
		if e := (*ssmtypes.TargetNotConnected)(nil); s.ephemeral && errors.As(err, &e) {
			err = fmt.Errorf("the launched instance is gone, possibly because of --ephemeral-lifetime, restart ssmproxy to launch another: %w", err)
		}
		return fwd, err
	}
	tryInstance := func(id string, bounded bool) (forwarder, error) {
		if !bounded {
			return start(ctx, id)
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		defer cancel()
		return start(attemptCtx, id)
	}
	var failed string
	var startErr error
	if s.current != "" {
		failed = s.current
		fwd, err := tryInstance(failed, s.hasAlternatives)
		if err == nil {
			return fwd, nil
		}
		startErr = fmt.Errorf("instance %s: %w", failed, err)
		if !unreachable(err) {
			return nil, startErr
		}
		s.log.Warn("the instance can't be reached", "instance", failed, "error", err)
		s.markFailed(failed)
		if ctx.Err() != nil {
			return nil, startErr // the next session uses another instance
		}
	}
	c, err := s.candidates(ctx, failed)
	if err != nil {
		return nil, errors.Join(startErr, err)
	}
	for {
		inst, more, err := c.next(ctx)
		if err != nil {
			return nil, errors.Join(startErr, err)
		}
		if inst == nil {
			if startErr == nil {
				startErr = c.noneUsable()
			}
			return nil, startErr
		}
		id := aws.ToString(inst.InstanceId)
		fwd, err := tryInstance(id, more)
		if err == nil {
			s.current = id
			// Earlier attempts failed and may no longer be running. Only
			// shorten the next attempt for a known usable alternative.
			s.hasAlternatives = more
			s.logSelected(*inst, c.matching)
			return fwd, nil
		}
		startErr = fmt.Errorf("instance %s: %w", id, err)
		if !unreachable(err) {
			return nil, startErr
		}
		s.log.Warn("the instance can't be reached", "instance", id, "error", err)
		s.markFailed(id)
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
	c, err := s.candidates(ctx, "")
	if err != nil {
		return "", err
	}
	inst, more, err := c.next(ctx)
	if err != nil {
		return "", err
	}
	if inst == nil {
		return "", c.noneUsable()
	}
	s.current = aws.ToString(inst.InstanceId)
	s.hasAlternatives = more
	s.logSelected(*inst, c.matching)
	return s.current, nil
}

// candidates are the instances to try, in order of preference.
type candidates struct {
	s        *selector
	matching int
	usable   []ec2types.Instance
	rest     []ec2types.Instance // not looked up in SSM yet
}

// candidates looks up the running instances, other than the one with ID except.
func (s *selector) candidates(ctx context.Context, except string) (*candidates, error) {
	instances, err := s.running(ctx)
	if err != nil {
		return nil, err
	}
	if len(instances) == 0 {
		return nil, fmt.Errorf("no running instance matches %s", formatFilters(s.filters))
	}
	s.pruneFailed(instances)
	c := &candidates{s: s, matching: len(instances)}
	c.rest = slices.DeleteFunc(instances, func(i ec2types.Instance) bool { return aws.ToString(i.InstanceId) == except })
	slices.SortFunc(c.rest, s.compare)
	return c, nil
}

// next returns the next usable instance, or nil if there is none, and whether
// there are more.
func (c *candidates) next(ctx context.Context) (inst *ec2types.Instance, more bool, err error) {
	for len(c.usable) < 2 && len(c.rest) > 0 {
		batch := c.rest[:min(len(c.rest), ssmBatch)]
		usable, err := c.s.usable(ctx, batch)
		if err != nil {
			if len(c.usable) > 0 {
				break // only whether there are more is unknown
			}
			return nil, false, err
		}
		for _, i := range batch {
			if usable[aws.ToString(i.InstanceId)] {
				c.usable = append(c.usable, i)
			}
		}
		c.rest = c.rest[len(batch):]
	}
	if len(c.usable) == 0 {
		return nil, false, nil
	}
	inst, c.usable = &c.usable[0], c.usable[1:]
	return inst, len(c.usable) > 0, nil
}

func (c *candidates) noneUsable() error {
	return fmt.Errorf("none of the %d running instances that match %s is online in SSM with agent version 3.1.1374.0 or later",
		c.matching, formatFilters(c.s.filters))
}

func (s *selector) logSelected(inst ec2types.Instance, matching int) {
	attrs := []any{"instance", aws.ToString(inst.InstanceId), "name", nameTag(inst), "vpc", aws.ToString(inst.VpcId)}
	if p := inst.Placement; p != nil {
		attrs = append(attrs, "zone", aws.ToString(p.AvailabilityZone))
	}
	s.log.Info("selected instance", append(attrs, "matching", matching)...)
}

func (s *selector) pruneFailed(instances []ec2types.Instance) {
	if len(s.failed) == 0 {
		return
	}
	live := make(map[string]struct{}, len(instances))
	for _, i := range instances {
		live[aws.ToString(i.InstanceId)] = struct{}{}
	}
	for id := range s.failed {
		if _, ok := live[id]; !ok {
			delete(s.failed, id)
		}
	}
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
		cmp.Compare(s.failed[idA], s.failed[idB]), // 0 if it never failed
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
	seen := make(map[string]bool)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("looking up instances: %w", err)
		}
		for _, r := range page.Reservations {
			for _, inst := range r.Instances {
				// Overlapping pages must not create a false alternative or
				// cause another attempt on the same instance during failover.
				id := aws.ToString(inst.InstanceId)
				if id != "" && !seen[id] {
					seen[id] = true
					instances = append(instances, inst)
				}
			}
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
	if version == "" {
		return false
	}
	var parsed []int
	for part := range strings.SplitSeq(version, ".") {
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 {
			return false
		}
		parsed = append(parsed, n)
	}
	for len(parsed) < len(minAgentVersion) {
		parsed = append(parsed, 0)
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
