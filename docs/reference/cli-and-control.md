# CLI & Control Socket Reference

Normative reference for the optional `wire` binary (`--features command`), driven by `x-tangent-lab-clic`.

---

## Invocation & Configuration Layering

`wire` is a root command (`#[derive(Clic)]`, `overrides = "both"`). Settings merge in order from lowest to highest precedence:

1. Built-in defaults
2. Configuration files passed with `-c` / `--config <path>` (repeatable; `.toml` or `.json`, merged left to right) or `WIRE_CONFIG`
3. `WIRE_*` environment variables (e.g. `WIRE_FORMAT=json`, `WIRE_DRAIN=5s`, `WIRE_FORWARDS__WEB__TO=127.0.0.1:9000`)
4. CLI arguments (flag form `--key=val` / `--key val` or bare `key=val`)

---

## Global Flags & Shortcuts

| Flag | Default | Purpose |
| --- | --- | --- |
| `-q`, `--quiet` | off | Suppress normal stdout lifecycle output (`clic::Verbosity`) |
| `--format text\|json` | `text` | Output format: plain text lines or NDJSON events |
| `-d`, `--drain <duration>` | none | Gracefully drain all active forwards on `SIGINT`/`SIGTERM` up to `<duration>` |
| `--control <path>` | none | Bind an owner-only (`0o600`) Unix control socket for dynamic `add`/`drop`/`list`/`stats` commands (also allows starting with zero initial forwards) |
| `-c`, `--config <path>` | none | Load a `.toml` or `.json` config file (repeatable) |
| `--unset <path>` | — | Clear an inherited config key |
| `--print-config [toml\|json]` | — | Print the merged effective configuration and exit `0` |
| `--print-default-config [toml\|json]` | — | Print default configuration schema and exit `0` |
| `--completions <bash\|zsh\|fish>` | — | Emit shell completion script and exit `0` |
| `-h`, `--help`, `-V`, `--version` | — | Print help or version and exit `0` |

### Single-Forward Shortcuts (`forwards.default.*`)

| Shortcut | Maps to |
| --- | --- |
| `-l`, `--listen` | `forwards.default.listen` |
| `-t`, `--to` | `forwards.default.to` |
| `-p`, `--protocol` | `forwards.default.protocol` |
| `-w`, `--workers` | `forwards.default.workers` |
| `--max-connections` | `forwards.default.max_connections` |
| `--connect-limit` | `forwards.default.connect_limit` |
| `--idle` | `forwards.default.idle` |
| `--max-duration` | `forwards.default.max_duration` |
| `--max-bytes` | `forwards.default.max_bytes` |
| `--keepalive` | `forwards.default.keepalive` |
| `--source` | `forwards.default.source` |
| `--mode` | `forwards.default.mode` |

### Named-Forward Prefix Shortcut

`f.<name>.<key>` (or `--f.<name>.<key>`) maps to `forwards.<name>.<key>` (both forms are accepted).

---

## `[forwards.<name>]` Schema

| Key | Type | Default | Purpose |
| --- | --- | --- | --- |
| `listen` | string | required | IP:port (`0` picks an ephemeral port), Unix socket path starting with `/` or `.`, or Linux `vsock://<cid>:<port>` (`0`/`any` picks an ephemeral port) |
| `to` | string | required | IPv4:port, bracketed IPv6 `[::1]:port`, `host:port`, Unix socket path (`/` or `.`), or concrete Linux `vsock://<cid>:<port>` |
| `protocol` | `"tcp"` \| `"udp"` | `"tcp"` | Transport for IP listeners (refused for Unix/vsock listeners) |
| `max_connections` | `usize` | `1024` | Concurrent connection limit across all `workers` of this forward (split evenly across workers) |
| `workers` | `usize >= 1` | `1` | Independent `SO_REUSEPORT` event loops (TCP/UDP IP listeners only) |
| `connect_limit` | duration | `"10s"` | Outbound TCP/vsock connect timeout (refused for UDP) |
| `idle` | duration | `"2m"` (UDP) / none (streams) | Quiet timeout per connection |
| `max_duration` | duration | none | Hard per-connection lifetime limit even while bytes flow |
| `max_bytes` | `u64` | none | Cumulative per-connection byte cap across both directions |
| `keepalive` | duration | none | TCP keepalive idle duration (`Keepalive::from_idle`; refused for UDP) |
| `source` | IP address | none | Outbound local source bind IP (TCP/UDP destinations only) |
| `mode` | octal string | none | Permission bits `0000`–`0777` (e.g. `"0660"` or `"0o660"`) for a listening Unix socket |

### Duration Grammar

Durations accept one or more `<integer><unit>` segments with optional whitespace (e.g. `300ms`, `10s`, `2m`, `1h30m`, `1d`). Supported units: `ns`/`nsec`/`nsecs`, `us`/`µs`/`μs`/`usec`/`usecs`, `ms`/`msec`/`msecs`, `s`/`sec`/`secs`, `m`/`min`/`mins`, `h`/`hr`/`hrs`/`hour`/`hours`, `d`/`day`/`days`.

### Relative Paths & Validation

- Unix socket paths starting with `.` in a config file resolve relative to that config file's directory; on the CLI they resolve relative to the current working directory.
- On macOS, `vsock://` endpoints are rejected during validation with an explicit error stating that `AF_VSOCK` is supported on Linux only.
- All forwards are validated before any socket is bound. If binding fails partway through startup, any Unix sockets already created by that startup are removed before exiting with code `1`.

---

## Output Formats (`--format text` and `--format json`)

Stdout events are emitted asynchronously through a dedicated writer thread backed by a bounded 4,096-line queue so a stalled stdout pipe never blocks data transfer or shutdown. If the queue fills, excess lines are dropped and counted; once space opens, a `dropped` notice is emitted before the next line.

| Event | `--format text` | `--format json` (NDJSON) |
| --- | --- | --- |
| Listener bound | `listening on <place>` | `{"event":"listening","place":"<place>"}` |
| Connection joined | `<place> <n> joined` | `{"event":"joined","place":"<place>","connection":<n>}` |
| Connection ended | `<place> <n> ended sent <s> received <r>` | `{"event":"ended","place":"<place>","connection":<n>,"sent":<s>,"received":<r>}` |
| Destination unreachable | `<place> <n> unreachable: <err>` | `{"event":"unreachable","place":"<place>","connection":<n>,"error":"<err>"}` |
| Reload succeeded | `reloaded` | `{"event":"reloaded"}` |
| Output queue overflow | `dropped <count> line(s)` | `{"event":"dropped","count":<count>}` |

UDP listeners append `/udp` to `<place>` (e.g. `127.0.0.1:5353/udp`).

---

## Live Config Reload (`SIGHUP`)

`SIGHUP` reloads only the `-c` / `--config` (or `WIRE_CONFIG`) files supplied at startup.

- If no config file was supplied at startup, `wire` writes `SIGHUP ignored: no config file was given` to `stderr` and changes nothing.
- Control-added forwards are never touched by `SIGHUP` reload (if a reloaded config file defines a name that collides with an existing control-added forward, that config entry is skipped with a notice on `stderr`).
- Reload transition rules:

| Change | Behavior |
| --- | --- |
| Unchanged forward | Untouched; zero interruption |
| Target (`to`), `source`, `connect_limit`, `max_duration`, `max_bytes`, or `keepalive` changed | Hot-swapped in place via `RwLock<Route>` for subsequent connections |
| Unix listening socket `mode` changed | Applied in place via `chmod` |
| Forward renamed on the same listening endpoint with matching bind settings | Existing listener carried over with zero downtime |
| New forward or move to a non-conflicting endpoint | Bound and started upfront before stopping/mutating anything; if validation or upfront binding fails, all running forwards remain untouched |
| Same-endpoint binding change (e.g. `workers`, `max_connections`, `idle`, `protocol`) | Old listener stopped before rebinding; failed rebind or `chmod` logs `reload failed` instead of `reloaded` |
| Removed config forward or replaced non-reused listener | Drained asynchronously off the main loop (respecting `--drain` when set) |

---

## `--control <path>` Unix Socket Protocol

When `--control <path>` is passed, `wire` creates a `0o600` Unix stream socket multiplexed non-blockingly on the main thread's `poll(2)` loop alongside signal notifications and background-drain completions.

### Limits & Hygiene

- Up to **64** concurrent connected control clients
- **8,192 bytes** maximum line length (oversized lines receive an `err` reply and close only that client)
- **256 KiB** maximum queued unread reply bytes per client (clients exceeding this bound are disconnected without blocking others)
- Valid UTF-8 required per command line
- Socket file is removed on clean exit only if its `(st_dev, st_ino)` still matches the inode created by this process

### Commands

Commands are newline-delimited (`\n` or `\r\n`):

| Command | Success Reply | Failure Reply |
| --- | --- | --- |
| `add <name> <key=value>...` | `ok <name> <place>` | `err <reason>` |
| `drop <name> [drain=<duration>]` | `ok <name>` (sent once drain finishes; does not block other clients or signals) | `err <reason>` |
| `list` | `ok <count>` followed by `<count>` lines of `<name> <place> -> <to>` | `err <reason>` |
| `stats [name]` | `ok <count>` followed by `<count>` lines of `<name> active=<a> accepted=<c> joined=<j> sent=<s> received=<r>` | `err <reason>` |

`add` accepts the same `[forwards.<name>]` keys as config files (e.g. `add api listen=127.0.0.1:0 to=127.0.0.1:9000 idle=30s max_bytes=1048576`).

---

## Signals & Exit Codes

### Signals

- **`SIGINT` / `SIGTERM`:**
  - Without `-d`/`--drain`: stops all forwards immediately, runs `on_end` callbacks, flushes stdout (bounded), removes process-owned Unix socket files, and exits `0`.
  - With `-d`/`--drain <duration>`: gracefully drains all active forwards (and any in-flight background `drop`/reload drains) concurrently up to `<duration>` while continuing to watch signals. A **second `SIGINT`/`SIGTERM`** during drain escalates immediately via `Handle::stop()` while still completing `on_end` callbacks and Unix socket cleanup.
- **`SIGHUP`:** reloads startup `-c` config files (see above).

### Exit Codes

| Code | Meaning |
| --- | --- |
| `0` | Clean shutdown on `SIGINT`/`SIGTERM`, or meta-flags (`--help`, `--version`, `--print-config`, `--print-default-config`, `--completions`) |
| `1` | Configuration, validation, or socket bind error |
| `2` | CLI argument parsing or usage error |
