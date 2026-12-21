# Rules for agents

fenced puts SCSI and NVMe persistent reservations on the disks of a TrueNAS HA
system, so that only one controller can write to them.

## Do not change

middleware depends on these. Change them only together with middleware.

- `fenced.fence.ExitCode` and its `(code, message)` values.
- The command line flags.
- The wait of 2 × interval + 1 seconds before fenced takes the disks, and the key
  that changes at each interval. middleware times a failover on this wait.
- The script `/usr/bin/fenced`, which `failover.fenced.run_info` looks for.
- The paths in `fenced/constants.py`.

## Toolchain

- Use Python 3.13 or later.
- The code runs only on Linux. On macOS, run mypy with `--platform linux`.

## Code

- Send every disk command through truenas_pydisk. fenced keeps no disk code of
  its own.
- fenced runs only on TrueNAS HA systems. Do not add code for disks that these
  systems do not have.
- Keep each file at 500 lines or less.
- Do not start the name of a module level variable, constant, function or method
  with an underscore.
- Give each module that has public names an `__all__` tuple. Put every name that
  the module defines in it, and every name that other modules import from it.
  Test modules do not need an `__all__` tuple.
- Give each module level variable that is not a string constant an immutable
  type. Use a tuple, a frozenset or a MappingProxyType.

## Changes

- A refactor does not change the behavior. A change to the behavior gets its own
  pull request and a test that fails without it.
- Test each change to the reservation logic on an HA pair before the merge. Fail
  over in both directions, reload fenced with SIGHUP, remove a disk, and run the
  old and the new fenced on the two controllers.

## Tests

- Before each commit, run `ruff check`, `ruff format --check`, `mypy`,
  `mypy --platform linux` and `pytest`.
- Make sure that each new test finds the problem that it is for. Break the code,
  see the test fail, and then put the code back.
- The version in `pyproject.toml` and the version of the first entry in
  `debian/changelog` must be the same. `tests/test_version.py` checks this.

## Claims

- Check each claim against the source before you write it in code, a comment, a
  commit message or a report.
- Write that a problem occurs only when you saw it occur. Name the system and the
  disks on which you saw it.
- When you did not see a problem occur, write that you expect it and give the
  reason.
- Cite the behavior of disks, the kernel and middleware by the specification, the
  manual or the file in the source.

## Commits

- Write a short subject. Wrap the body at 72 columns.
- Say what changed and why the old behavior was wrong.
- Do not add attribution trailers, tool names or model names.

## Writing

Use ASD-STE100 Simplified Technical English and plain English in comments, docstrings, commit messages and documentation.

- Write few comments. Write a comment only for complex logic or a decision
  that is not clear.
- Use plain words.
- Use American spelling, such as behavior, color, center and canceled.
- Keep each thought in one complete sentence rather than breaking it into
  short sentences or fragments.
- Do not glue separate thoughts into one sentence with commas, colons or
  semicolons.
- Leave out asides and clauses that the reader does not need.
- Do not repeat what the code says. Leave out history and figures from a
  single run.
