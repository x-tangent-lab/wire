# wire: rules for anyone working in this repository

These are the owner's rules. They come before any preference of yours.

## One place for everything

- Every piece of logic, every definition and every statement in a document lives in exactly one place: the right one. Never duplicate. When something is needed twice, it moves to a shared place, or one side depends on the other.
- No dead code: no prototypes, reference copies, commented-out code or unused paths.
- The spec of the crate is `docs/spec.md` (with architecture decision records in `docs/adr/`): what it does, what was decided and by whom, what is not built and what is open. A change to what the crate does changes it too, in the same pull request.

## A library and a command, with a scope

- The repository uses a virtual Cargo workspace under `crates/` (`crates/wire/` -> `x-tangent-lab-wire`, library name `wire`, optional binary `wire` behind `--features command`). It holds no logic that belongs to another scope.
- The command does the job from configuration files, environment variables, and CLI arguments via `clic`, holding what the library is given under the same names. It builds strictly on the library's public API and adds no transport capability the library lacks; CLI and daemon lifecycle (`SIGHUP` reload, `--control`, Unix socket file handling, stdout formatting) belong to the command.
- It knows nothing of the projects that use it, and names none: not in its code, its comments, its messages, its README or its examples.
- Each file states its scope at its top, and holds nothing that belongs to another file's scope.
- It is a generic solution to its problem. Do not assume it has one user: when it can offer everything its mechanism allows, it does.
- The README states the crate's scope and shows a few toy examples, each showing several of the crate's capabilities, with comments that name each one. An example is a file for the command wherever a file can say it, with the same in code folded below it. The tests run the code.
- The version of each dependency is in one place, the manifest.

## Tests

- Test what is critical or difficult, and nothing else. No test exists for the sake of having one.
- Where a test is worth writing, cover the edge cases, and check invariants and properties instead of single examples.

## The owner stays in the loop

- Do not add a feature or a solution the owner did not ask for. Propose it and wait.
- Change nothing in the library without the owner's yes: not to fix a bug, not to add a feature. Say what is wrong or missing and what the change would be, and wait.
- Before building, say what you will build and where its files go, so the owner can correct you. The owner must be able to understand how each thing works and where it lives.
- Present an interface to the owner as bullet points of what it can do, not as code.

## Commits and pull requests

- Commit, push and merge to `main` without asking.
- A commit is small and atomic: one type of change.
- A commit message is one concise sentence that says what the commit does, in the imperative, with no tag and no final period: `Say what a connection carried each way`.
- Each small milestone is a pull request.
- A branch is named `<handle>/<type>/<name>`, such as `gleize/fix/quiet-time-of-udp`. The type is `fix`, `feature`, `refactor`, `cleaning` or `experimental`.
- A pull request's title is an imperative sentence of 30 to 80 characters, like a commit message. A fix names the problem first, then the solution.
- A pull request's description has no template. It says why first, in one paragraph or under `## Motivation`. Then `## Design` has one bullet per notable choice, with its key words in bold. It ends with `## Tests`, or with one line that says which checks pass.
- CI checks every pull request: the format, the lints with every warning refused, and the tests. A pull request is merged once that run has passed.
- A pull request is merged with a merge commit.
- A version is a tag on `main`, such as `v0.1.0`, on a commit whose check passed.
- No credit to an AI in a commit or a pull request.

## Priorities

- Correctness first, then execution speed, then resource use, then maintainability.
- The least code for the most capability.
