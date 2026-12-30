# ssmproxy

An HTTP(S) and SOCKS5 proxy on localhost that connects to destinations from an EC2 instance, using
[AWS Systems Manager Session Manager](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager.html).
It reaches whatever the instance can reach, such as private EKS endpoints and RDS databases, without a VPN, SSH,
inbound security group rules or the `session-manager-plugin`. Clients without proxy support can use forwarded local
ports. Built on
[ssmsession](https://github.com/bored-engineer/ssmsession).

## Usage

With Go 1.26 or later:

```bash
go install github.com/bored-engineer/ssmproxy@latest
```

```bash
ssmproxy --profile prod --region us-east-1 i-0123456789abcdef0
```

HTTP and SOCKS5 are served on the same port, `127.0.0.1:1080` by default:

```bash
curl -x http://127.0.0.1:1080 https://service.internal/
```

```bash
curl -x socks5h://127.0.0.1:1080 https://service.internal/
```

The instance can also be [selected automatically](#targets), for example from a VPC:

```bash
ssmproxy --profile prod --region us-east-1 vpc-0123456789abcdef0 tag:Role=bastion
```

Without a suitable instance, have one [launched](#ephemeral-instances) for as long as the proxy runs:

```bash
ssmproxy --profile prod --region us-east-1 --ephemeral vpc-0123456789abcdef0
```

| Flag | Default | |
| --- | --- | --- |
| `--listen` | `127.0.0.1:1080` | Address to serve the proxy on, empty to disable (when using `-L`) |
| `-L`, `--local` | | Forward a local port, as `[bind_address:]port:host:hostport`. Binds to `127.0.0.1` by default. An explicit `*` or empty bind address selects all interfaces |
| `--profile`, `--region` | from the environment | AWS configuration |
| `--idle-timeout` | `5m` | Close a session after this long without connections, `0` to disable |
| `--sessions` | `1` | Use up to this many sessions per destination, see [Throughput](#throughput) |
| `--reason` | | Text recorded in the SSM session history |
| `--fast` | | Disable the limit of about 1 MB/s on sending to a destination |
| `--ephemeral`, `--ephemeral-…` | | Launch an instance and terminate it on exit, see [Ephemeral instances](#ephemeral-instances) |
| `-v`, `--verbose` | | Log every connection |
| `--version` | | Print the version and exit |

### Targets

| Target | |
| --- | --- |
| `i-0123456789abcdef0` | This instance |
| `vpc-…`, `subnet-…`, `sg-…` | Instances in a VPC or subnet, or with a security group |
| `10.0.0.1` | The instance with this primary private IPv4 address |
| `bastion` | Instances with this `Name` tag |
| `tag:Role=bastion` | Instances with this tag |
| `availability-zone=us-east-1a` | Any other [filter of EC2](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DescribeInstances.html), as `filter=value` |
| `mi-…`, `ecs:<cluster>_<task ID>_<runtime ID>` | A hybrid-activated node or ECS container, which can't be combined with other targets |

Names and values may contain the wildcards `*` and `?`, which need quotes in most shells. Several targets narrow down the
selection. Targets of the same kind are alternatives. For example, `vpc-01234567 vpc-89abcdef tag:Role=bastion` selects
a bastion in either VPC, and `i-01234567 i-89abcdef` selects either instance. Use full IDs, since short names like
`vpc-a` are matched against the `Name` tag. The instances of an Auto Scaling group have the tag
`tag:aws:autoscaling:groupName=<name>`.

When you specify a single instance ID, the proxy uses it directly. For automatic selection, only instances that are
running, online in SSM and have a [supported agent](#requirements) are considered. The proxy prefers instances in this order:

1. On-demand instances before spot instances
2. Those launched longest ago first
3. By instance ID

The selected instance is logged, and used for all destinations until a session can't be started because it is not
connected or does not respond. Then the next one is used, and those that failed are only tried again after all others.
Other errors, such as missing permissions, do not select another instance.

Instances of the same VPC may be in security groups that can reach different destinations. Add a tag or security group
if the wrong one is selected.

### Ephemeral instances

With `--ephemeral`, the proxy launches an instance, waits until it is online in SSM, which usually takes less than a
minute, and terminates it on exit. The targets are where to launch it: the ID of a VPC, or of one or more subnets, and optionally
of security groups.

```bash
ssmproxy --ephemeral --ephemeral-instance-profile ssm --ephemeral-tag Owner=me vpc-0123456789abcdef0 sg-0123456789abcdef0
```

| Flag | Default | |
| --- | --- | --- |
| `--ephemeral-type` | `t4g.nano` | Instance type |
| `--ephemeral-ami` | latest Amazon Linux 2023 | ID of an AMI, or `resolve:ssm:<parameter>`. The default matches the architecture of the instance type |
| `--ephemeral-instance-profile` | | Name or ARN of the instance profile, see below |
| `--ephemeral-tag` | `Name=ssmproxy-ephemeral` | Another tag for the instance, its volumes and network interface, as `key=value`. May be repeated |
| `--ephemeral-lifetime` | `12h` | The instance terminates itself after this long |

- **Permissions of the instance:** it needs an instance profile with the policy `AmazonSSMManagedInstanceCore`. This is not
  necessary if
  [Default Host Management Configuration](https://docs.aws.amazon.com/systems-manager/latest/userguide/fleet-manager-default-host-management-configuration.html)
  is enabled in the region. The proxy does not create IAM resources.
- **Subnet:** those with a default route to anything but an internet gateway, such as a NAT gateway, are preferred. In
  a subnet with an internet gateway, the instance gets a public IPv4 address, which it needs to reach SSM. Subnets
  without a default route are only used if there are no others or if specified, and need VPC endpoints for SSM.
- **Security groups:** the default one of the VPC is used unless others are specified. They must allow outbound HTTPS to
  SSM and connections to the destinations. No inbound rules are needed.
- **Lifetime:** if the proxy can't terminate the instance, for example because it was killed or its credentials expired, the
  instance still shuts down after `--ephemeral-lifetime`, which terminates it. This also happens while the proxy is in
  use, and it has to be restarted then. A custom AMI must run user data with cloud-init for this.
- **Cost:** in `us-east-1`, about $0.005 per hour, or $0.01 with a public address.

### Kubernetes

```yaml
clusters:
  - name: private
    cluster:
      server: https://0123456789ABCDEF.gr7.us-east-1.eks.amazonaws.com
      proxy-url: http://127.0.0.1:1080
```

### Databases

Many graphical clients have a setting for a SOCKS proxy, and JDBC drivers generally honor
`-DsocksProxyHost=127.0.0.1 -DsocksProxyPort=1080`.

`psql` and `mysql` do not support proxies. Forward a local port with `-L` instead, which has the syntax of `ssh -L` and
may be repeated. Enclose IPv6 literals in brackets, for example `-L '[::1]:5432:[fd00::1]:5432'`. To run only the
port forwards, pass `--listen=`.

```bash
ssmproxy -L 5432:mypg.abc123.us-east-1.rds.amazonaws.com:5432 -L 3306:mysql.abc123.us-east-1.rds.amazonaws.com:3306 i-0123456789abcdef0
```

With `hostaddr`, `psql` still verifies the certificate against the real name:

```bash
psql "host=mypg.abc123.us-east-1.rds.amazonaws.com hostaddr=127.0.0.1 sslmode=verify-full sslrootcert=global-bundle.pem dbname=app user=me"
```

`mysql` needs `127.0.0.1`, as it takes `localhost` to mean a Unix socket. It can verify the certificate authority, but not
the name:

```bash
mysql --host=127.0.0.1 --port=3306 --ssl-mode=VERIFY_CA --ssl-ca=global-bundle.pem --user=me -p app
```

### Throughput

A session is limited to about 1 MB/s in each direction, which all of its connections share. By default all connections
to a destination use one session. With `--sessions` they are spread over several, which helps tools that transfer data
over parallel connections:

```bash
ssmproxy --sessions 4 -L 5432:mypg.abc123.us-east-1.rds.amazonaws.com:5432 i-0123456789abcdef0
```

```bash
pg_dump --host=127.0.0.1 --username=me --format=directory --jobs=4 --file=dump app
```

A single connection does not get any faster, as it can't be split over sessions. Another session is started when all
others of the destination are in use, even if their connections are silent, and the new connection waits for it. If
startup fails or takes longer than 10 seconds, the connection shares another session as soon as one is available.

## How it works

An SSM port forwarding session has a fixed destination, but can carry many connections. `ssmproxy` starts a session for
the first connection to each `host:port`, shares it with later connections, and terminates it when it is idle or the
proxy exits. The first connection to a destination is therefore slower than the rest. Sessions are started one at a
time, as AWS allows only a few per second.

Names are resolved by the instance if the client sends them. HTTP proxies always do, SOCKS5 clients may resolve them
locally: use `socks5h://` where there is a choice. `localhost` is the instance itself.

## Requirements

The instance needs SSM agent 3.1.1374.0 or later. The caller needs these permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "ssm:StartSession",
      "Resource": [
        "arn:aws:ec2:us-east-1:111122223333:instance/i-0123456789abcdef0",
        "arn:aws:ssm:*::document/AWS-StartPortForwardingSession",
        "arn:aws:ssm:*::document/AWS-StartPortForwardingSessionToRemoteHost"
      ]
    },
    {
      "Effect": "Allow",
      "Action": ["ssm:ResumeSession", "ssm:TerminateSession"],
      "Resource": "arn:aws:ssm:*:*:session/${aws:userid}-*"
    }
  ]
}
```

Selecting an instance by anything other than its ID also needs `ec2:DescribeInstances` and
`ssm:DescribeInstanceInformation`, which only support `"Resource": "*"`, and `ssm:StartSession` for the instances that may
be selected.

`--ephemeral` needs the following instead, in addition to `ssm:ResumeSession` and `ssm:TerminateSession` as above.
`iam:PassRole` is only needed with `--ephemeral-instance-profile`, for the role in it, and `ec2:DescribeInstanceTypes`
only with `--ephemeral-type`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "ec2:DescribeInstances",
        "ec2:DescribeInstanceTypes",
        "ec2:DescribeRouteTables",
        "ec2:DescribeSubnets",
        "ec2:RunInstances",
        "ssm:DescribeInstanceInformation",
        "ssm:GetConnectionStatus",
        "ssm:GetServiceSetting"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": "ssm:GetParameters",
      "Resource": "arn:aws:ssm:*::parameter/aws/service/ami-amazon-linux-latest/*"
    },
    {
      "Effect": "Allow",
      "Action": "ec2:CreateTags",
      "Resource": "*",
      "Condition": {"StringEquals": {"ec2:CreateAction": "RunInstances"}}
    },
    {
      "Effect": "Allow",
      "Action": "ec2:TerminateInstances",
      "Resource": "*",
      "Condition": {"StringEquals": {"aws:ResourceTag/Name": "ssmproxy-ephemeral"}}
    },
    {
      "Effect": "Allow",
      "Action": "ssm:StartSession",
      "Resource": "arn:aws:ec2:*:*:instance/*",
      "Condition": {"StringEquals": {"ssm:resourceTag/Name": "ssmproxy-ephemeral"}}
    },
    {
      "Effect": "Allow",
      "Action": "ssm:StartSession",
      "Resource": [
        "arn:aws:ssm:*::document/AWS-StartPortForwardingSession",
        "arn:aws:ssm:*::document/AWS-StartPortForwardingSessionToRemoteHost"
      ]
    },
    {
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::111122223333:role/ssm",
      "Condition": {"StringEquals": {"iam:PassedToService": "ec2.amazonaws.com"}}
    }
  ]
}
```

Sessions encrypted with KMS also need `kms:GenerateDataKey`. `AWS-StartPortForwardingSession` is only used for ports of
the instance itself.

## Limitations

- **There is no authentication.** Any local user or process can use the proxy and forwarded ports, and so can anyone
  who can reach them if `--listen` or `-L` bind to other than a loopback address.
- **The agent refuses some destinations**, also if a name resolves to them. The session then ends with
  `Forwarding to IP address … is forbidden`. This applies to:
  - Its [deny list](https://github.com/aws/amazon-ssm-agent/blob/3.3.6133.0/agent/appconfig/constants.go#L282-L283),
    such as the instance metadata service (`169.254.169.254`), the VPC DNS resolver, Amazon Time Sync and, in recent
    versions, the credentials of ECS and EKS. It can be changed on the instance with
    [`DeniedPortForwardingRemoteIPs`](https://github.com/aws/amazon-ssm-agent/blob/3.3.6133.0/README.md?plain=1#L222).
  - The [first four addresses and the last one](https://github.com/aws/amazon-ssm-agent/blob/3.3.6133.0/agent/session/plugins/port/port.go#L413-L434)
    of the primary CIDR block of the VPC, which include its DNS resolver.
  - In recent versions, loopback addresses. `localhost`, `127.0.0.1` and `::1` still work, as `ssmproxy` uses another
    document for the instance itself.
- The agent connects after the session has accepted a connection. If the destination refuses it, `CONNECT` and SOCKS5
  clients see a successful connection that is closed immediately. The reason is logged.
- Throughput is limited to about 1 MB/s per session and direction, as with the official plugin. `--fast` removes the
  limit on sending. The agent limits what it sends itself, so receiving is not any faster. `--sessions` only helps
  parallel connections.
- Connections in the same session share flow control: one that is not read from can stall the others.
- SSM ends sessions that are idle for 20 minutes by default, and all sessions after the maximum duration if one is
  configured. This closes their connections. New connections start a new session.
- Only local forwards are supported. SSM has no equivalent of `ssh -R`, which listens on the remote side.
- SSM has no half-close. When a client stops sending, the connection is closed once the destination has been silent for
  2 seconds.
- A session per destination makes this a poor fit for general web browsing.
- Only TCP is supported: SOCKS5 `BIND` and `UDP ASSOCIATE`, and SOCKS4, are not.

## Development

The tests need no access to AWS:

```bash
go test -race ./...
```

[End-to-end tests](e2e_test.go) with ephemeral instances run [weekly](.github/workflows/e2e.yml).

See [SECURITY.md](SECURITY.md) for how to report a vulnerability.

## License

[MIT](LICENSE)
