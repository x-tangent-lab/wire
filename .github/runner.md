# The runner of the CI

CI runs on a machine of ours, which serves every repository of the organisation and runs several jobs at the same time. Jobs wait when the machine is off.

Each job runs as the user who set the runner up, with everything that user can reach, and does what the workflow of the pull request says. That is acceptable only while every repository of the organisation is private and every author is trusted.

## What this repository needs of it

- Linux, with `git`, `rustup`, and the `vsock_loopback` kernel module loaded (required by `tests/vsock.rs` when `CI` is set).
- A key of that user that reads, over SSH, the private repositories that crates are fetched from. Cargo fetches them with the `git` of the machine, as `.cargo/config.toml` says.

## What it keeps

The runner is several copies of GitHub's runner program, and a job runs on any of them. What cargo builds stays in `_work/wire/wire-target`, and the pinned `cimple` binary stays in `_work/wire/wire-cimple-bin`, from one run to the next. Deleting those folders makes the next run on that copy rebuild them.
