# CI Runner Configuration

Linux CI runs on GitHub-hosted `ubuntu-latest` using a pinned, SHA-256-verified public `cimple` release binary ([`.github/actions/install-cimple/action.yml`](actions/install-cimple/action.yml)) to execute [`ci.cimple`](../ci.cimple) (`--base <pull_request.base.sha>` with `fetch-depth: 2` on pull requests, and `--everything` on pushes to `main` and release tags). macOS CI runs on GitHub-hosted `macos-latest` to verify `kqueue`, self-pipe wakeups/signals, `recvmsg`/`sendmsg` `IP_PKTINFO` UDP forwarding, CLI lifecycle, and release binaries on real macOS.

When the Linux runner kernel provides `vsock_loopback`, CI loads it and sets `REQUIRE_VSOCK=1` so full loopback `AF_VSOCK` tests are enforced; when a hosted kernel omits the module, `AF_VSOCK` address-parsing tests still run while loopback binds skip cleanly.

## Security boundary

- Workflows pin all third-party GitHub Actions to full commit SHAs, verify the downloaded `cimple` binary against an exact pinned SHA-256 checksum, and declare minimal `permissions` (`contents: read` by default).
- Publishing uses keyless OIDC Trusted Publishing scoped to a protected GitHub Environment (`crates-io`) plus SLSA build provenance attestations on GitHub Release assets.
- This repository operates in **issues-only** mode (no external pull requests; see [`CONTRIBUTING.md`](../CONTRIBUTING.md)).

## Local verification

Any Linux (`x86_64`) developer machine with `cimple`, `rustup`, `git`, `python3`, and `cargo-deny` can run the exact same pipeline as CI:

```bash
cimple run -c ci.cimple --base origin/main  # selective pull-request suite
cimple run -c ci.cimple --everything        # full suite including release, stress, and bench
```
