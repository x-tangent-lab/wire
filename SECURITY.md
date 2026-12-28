# Security Policy

## Supported Versions

Security fixes are released on the latest `0.x` minor release (and the latest major release once `1.0.0` is tagged).

## Reporting a Vulnerability

**Do not open a public GitHub issue for security vulnerabilities.**

Report vulnerabilities privately through GitHub Security Advisories:

- https://github.com/x-tangent-lab/wire/security/advisories/new

Include as much of the following as you can:
- Affected component and version (`tcp`, `unix`, `vsock`, `udp`, `Bridge`, `poller`, `copy`, `datagram`, or the `wire` CLI / `--control` socket / `SIGHUP` reload).
- Minimal reproduction configuration or Rust API invocation and OS/kernel details.
- Impact assessment (file-descriptor or memory leak, CPU spin or denial of service under adversarial peers, bypass of `max_connections`/`max_bytes`/`max_duration`/`idle` limits, `--control` socket permission or buffer-bound bypass, Unix socket symlink/cleanup race, or unsound `unsafe` memory/ABI handling).

## Response Timeline

- **Acknowledgement:** within 72 hours.
- **Triage & plan:** within 7 days.
- **Fix & coordinated disclosure:** we coordinate fix release and advisory publication with the reporter before publishing details.
