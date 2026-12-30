# Security policy

Please [report vulnerabilities privately](https://github.com/bored-engineer/ssmproxy/security/advisories/new)
rather than in a public issue. Include the output of `ssmproxy --version` and how to reproduce the problem.

Only the latest release is supported.

The proxy and forwarded ports have no authentication by design, see [Limitations](README.md#limitations). Access to them
by anything that can reach the listener is not a vulnerability, including other local users and processes, and web pages
through DNS rebinding.
