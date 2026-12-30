package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
)

// The end-to-end tests run ssmproxy with instances that it launches. They need
// access to AWS, a VPC with a public subnet, and an instance profile for SSM:
//
//	SSMPROXY_E2E_VPC=vpc-0123456789abcdef0 SSMPROXY_E2E_INSTANCE_PROFILE=ssm \
//	  go test -v -run TestEndToEnd .
type endToEnd struct {
	vpc, profile string
	ec2          *ec2.Client
}

func newEndToEnd(t *testing.T) endToEnd {
	t.Helper()
	e := endToEnd{vpc: os.Getenv("SSMPROXY_E2E_VPC"), profile: os.Getenv("SSMPROXY_E2E_INSTANCE_PROFILE")}
	if e.vpc == "" || e.profile == "" {
		t.Skip("SSMPROXY_E2E_VPC and SSMPROXY_E2E_INSTANCE_PROFILE are not set")
	}
	t.Parallel()
	cfg, err := config.LoadDefaultConfig(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e.ec2 = ec2.NewFromConfig(cfg)
	return e
}

func (e endToEnd) instance(t *testing.T, id string) ec2types.Instance {
	t.Helper()
	out, err := e.ec2.DescribeInstances(context.Background(), &ec2.DescribeInstancesInput{InstanceIds: []string{id}})
	if err != nil {
		t.Fatal(err)
	}
	return out.Reservations[0].Instances[0]
}

func TestEndToEnd(t *testing.T) {
	e := newEndToEnd(t)
	proxy, forward := freeAddress(t), freeAddress(t)
	tag := "Test=" + rand.Text()
	p := startBinary(t, "--ephemeral", "--ephemeral-instance-profile", e.profile, "--ephemeral-tag", tag,
		"--listen", proxy, "-L", strings.TrimPrefix(forward, "127.0.0.1:")+":localhost:22", "--verbose", e.vpc)
	id := p.waitOnline(t)
	p.waitLog(t, "msg=listening", 10*time.Second)
	address := aws.ToString(e.instance(t, id).PublicIpAddress)
	t.Logf("instance %s has address %s", id, address)

	viaHTTP, viaSOCKS := e2eClient(t, "http://"+proxy), e2eClient(t, "socks5h://"+proxy)
	// checkAddress checks that requests come from the instance.
	checkAddress := func(t *testing.T, c *http.Client, url string) {
		t.Helper()
		if got := strings.TrimSpace(string(get(t, c, url, ""))); got != address {
			t.Errorf("%s was requested from %q, want %q", url, got, address)
		}
	}
	const checkIP = "checkip.amazonaws.com"
	t.Run("HTTP", func(t *testing.T) { checkAddress(t, viaHTTP, "http://"+checkIP+"/") })
	t.Run("CONNECT", func(t *testing.T) { checkAddress(t, viaHTTP, "https://"+checkIP+"/") })
	t.Run("SOCKS5", func(t *testing.T) { checkAddress(t, viaSOCKS, "https://"+checkIP+"/") })
	t.Run("parallel", func(t *testing.T) {
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() { checkAddress(t, viaHTTP, "https://"+checkIP+"/") })
			wg.Go(func() { checkAddress(t, viaSOCKS, "https://"+checkIP+"/") })
		}
		wg.Wait()
	})
	if n := strings.Count(p.log.String(), `msg="session started" destination=`+checkIP+":443"); n != 1 {
		t.Errorf("started %d sessions for the same destination", n)
	}
	t.Run("download", func(t *testing.T) {
		const url, part = "https://amazon-ssm-us-west-2.s3.us-west-2.amazonaws.com/3.3.6133.0/debian_arm64/amazon-ssm-agent.deb", "bytes=0-5242879"
		got, want := get(t, viaHTTP, url, part), get(t, &http.Client{Timeout: time.Minute}, url, part)
		if len(want) != 5<<20 || sha256.Sum256(got) != sha256.Sum256(want) {
			t.Errorf("got %d bytes that differ from the %d without the proxy", len(got), len(want))
		}
	})

	// The instance itself uses another document of SSM than other hosts.
	const banner = "SSH-2.0-"
	t.Run("the instance itself", func(t *testing.T) {
		_, r := connect(t, proxy, "localhost:22")
		if b, err := r.Peek(len(banner)); string(b) != banner {
			t.Errorf("got %q, %v", b, err)
		}
	})
	t.Run("local forward", func(t *testing.T) {
		conn, err := net.Dial("tcp", forward)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(time.Minute))
		b := make([]byte, len(banner))
		if _, err := io.ReadFull(conn, b); string(b) != banner {
			t.Errorf("got %q, %v", b, err)
		}
	})
	t.Run("refused", func(t *testing.T) {
		_, r := connect(t, proxy, "localhost:1")
		if b, err := io.ReadAll(r); len(b) != 0 {
			t.Errorf("got %q, %v", b, err)
		}
		p.waitLog(t, `msg="the instance could not connect" destination=localhost:1`, 10*time.Second)
	})
	// As documented in the README.
	t.Run("denied by the agent", func(t *testing.T) {
		conn, err := net.Dial("tcp", proxy)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(time.Minute))
		_, _ = io.WriteString(conn, "CONNECT 169.254.169.254:80 HTTP/1.1\r\nHost: 169.254.169.254:80\r\n\r\nGET / HTTP/1.0\r\n\r\n")
		if b, _ := io.ReadAll(conn); bytes.Contains(b, []byte("HTTP/1.0")) {
			t.Errorf("got %q", b)
		}
		p.waitLog(t, `reason="Forwarding to IP address 169.254.169.254 is forbidden`, 10*time.Second)
	})

	// Without --ephemeral, the same instance is found by its tag.
	t.Run("select", func(t *testing.T) {
		proxy := freeAddress(t)
		p := startBinary(t, "--listen", proxy, e.vpc, "tag:"+tag)
		p.waitLog(t, "msg=listening", 30*time.Second)
		if !strings.Contains(p.log.String(), `msg="selected instance" instance=`+id) {
			t.Error("another instance was selected")
		}
		checkAddress(t, e2eClient(t, "http://"+proxy), "https://"+checkIP+"/")
		p.interrupt(t)
	})

	p.interrupt(t)
	if state := e.instance(t, id).State.Name; state != ec2types.InstanceStateNameShuttingDown && state != ec2types.InstanceStateNameTerminated {
		t.Errorf("the instance is still %s", state)
	}
}

// TestEndToEndLifetime checks that an instance terminates itself if ssmproxy is
// killed.
func TestEndToEndLifetime(t *testing.T) {
	e := newEndToEnd(t)
	p := startBinary(t, "--ephemeral", "--ephemeral-instance-profile", e.profile, "--ephemeral-lifetime", minLifetime.String(),
		"--listen", freeAddress(t), e.vpc)
	id := p.waitOnline(t)
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(minLifetime + 2*time.Minute); ; time.Sleep(10 * time.Second) {
		inst := e.instance(t, id)
		switch inst.State.Name {
		case ec2types.InstanceStateNameShuttingDown, ec2types.InstanceStateNameTerminated:
			if inst.StateReason == nil || aws.ToString(inst.StateReason.Code) != "Client.InstanceInitiatedShutdown" {
				t.Errorf("the instance was terminated for another reason: %+v", inst.StateReason)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("instance %s is still %s", id, inst.State.Name)
		}
	}
}

func e2eClient(t *testing.T, proxy string) *http.Client {
	t.Helper()
	u, err := url.Parse(proxy)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(u), DisableKeepAlives: true}, Timeout: time.Minute}
}

// get returns the body of url, or the given range of it.
func get(t *testing.T, c *http.Client, url, part string) []byte {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Error(err)
		return nil
	}
	if part != "" {
		req.Header.Set("Range", part)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Error(err)
		return nil
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode/100 != 2 {
		t.Errorf("%s: %s, %v", url, resp.Status, err)
	}
	return body
}

// connect opens a tunnel to destination.
func connect(t *testing.T, proxy, destination string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", proxy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(time.Minute))
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %[1]s\r\n\r\n", destination); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %s", resp.Status)
	}
	return conn, r
}

// freeAddress returns a loopback address that nothing listens on.
func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// process is a running ssmproxy.
type process struct {
	cmd    *exec.Cmd
	log    logBuffer
	exited chan struct{}
	err    error // of Wait, once exited is closed
}

// startBinary builds and starts ssmproxy. It is interrupted at the end of the
// test, if it is still running, so that it terminates its instance.
func startBinary(t *testing.T, args ...string) *process {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "ssmproxy")
	if out, err := exec.Command("go", "build", "-race", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("building: %v\n%s", err, out)
	}
	p := &process{cmd: exec.Command(binary, args...), exited: make(chan struct{})}
	p.cmd.Stderr = &p.log
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.exited)
	}()
	t.Cleanup(func() {
		_ = p.cmd.Process.Signal(os.Interrupt)
		select {
		case <-p.exited:
		case <-time.After(time.Minute):
			_ = p.cmd.Process.Kill()
			<-p.exited
		}
		t.Logf("ssmproxy %s:\n%s", strings.Join(args, " "), &p.log)
	})
	return p
}

// interrupt stops ssmproxy, which must terminate its sessions and exit cleanly.
func (p *process) interrupt(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.exited:
	case <-time.After(time.Minute):
		t.Fatal("ssmproxy did not exit")
	}
	if p.err != nil {
		t.Errorf("ssmproxy: %v", p.err)
	}
	if log := p.log.String(); strings.Contains(log, `level=WARN msg="closing session"`) || strings.Contains(log, "could not be terminated") {
		t.Error("ssmproxy left something behind")
	}
}

var onlineInstance = regexp.MustCompile(`msg="instance is online" instance=(i-[0-9a-f]+)`)

// waitOnline returns the ID of the instance launched by ssmproxy.
func (p *process) waitOnline(t *testing.T) string {
	t.Helper()
	p.waitLog(t, `msg="instance is online"`, onlineTimeout+launchTimeout)
	return onlineInstance.FindStringSubmatch(p.log.String())[1]
}

func (p *process) waitLog(t *testing.T, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for !strings.Contains(p.log.String(), want) {
		select {
		case <-time.After(50 * time.Millisecond):
		case <-p.exited:
			if !strings.Contains(p.log.String(), want) {
				t.Fatalf("ssmproxy exited before it logged %q: %v", want, p.err)
			}
		case <-deadline:
			t.Fatalf("ssmproxy did not log %q within %s", want, timeout)
		}
	}
}

// logBuffer is a buffer that can be read while it is written to.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
