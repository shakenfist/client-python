# Agents Guide

## Project Overview

This is the official Python REST API client and CLI (`sf-client`) for
[Shaken Fist](https://github.com/shakenfist/shakenfist), a minimal
cloud platform.

## Quick Start

```bash
# Install with test dependencies
pip install -e ".[test]"

# Install with VDI console support (ryll viewer)
pip install -e ".[vdi]"

# Run unit tests
stestr run

# Run flake8 on changed files
tox -eflake8

# Run all tox environments
tox

# Install the pre-commit hooks (actionlint, shellcheck, skillsaw,
# source size ratchet, tox)
pre-commit install
```

## Key Files

| File | Purpose |
|------|---------|
| `shakenfist_client/apiclient.py` | REST API client library |
| `shakenfist_client/main.py` | CLI entry point, plugin loading |
| `shakenfist_client/util.py` | Shared utilities |
| `shakenfist_client/commandline/*.py` | CLI subcommands (Click-based) |
| `shakenfist_client/tests/` | Unit tests |
| `tools/flake8wrap.sh` | Flake8 wrapper for CI |
| `tools/gitleaks-scan.sh` | Credential scan of the git history, with a positive control |
| `tools/wave0-scan.sh` | MERGE-TEMPLATE.md's Wave 0 scanners, over a contributor's commits as data |
| `tools/check-bidi.sh` | Bidi and zero-width codepoint scan (Trojan Source) |
| `MERGE-TEMPLATE.md` | How a pull request from a fork is reviewed and merged; read it before approving CI on one |
| `REVIEW-STATE-TEMPLATE.md` | Copied to `REVIEW-STATE.md` at the start of such a review, and left unstaged |
| `docs/` | User facing documentation, indexed from README.md |
| `docs/plans/index.md` | Register for phased plans; add a row when starting one |
| `pyproject.toml` | Package metadata and dependencies |

## Before You Simplify Anything

Several things in this client look like tidy-up targets and are not: a
filter that looks redundant, two columns that look like they should be
one, a capability gate that raises where its neighbour stays silent.
Each has been "simplified" at least once already.

They are written down once, in
[docs/code-invariants.md](docs/code-invariants.md), with what breaks
when each one goes. Read the section that covers the area you are
about to change before changing it:

| Area | Invariants | User-facing documentation |
|------|-----------|---------------------------|
| VDI consoles (`apiclient.py`, `commandline/instance.py`) | token never reaches a bearer header, two redaction mechanisms that are not interchangeable | `docs/vdi-console.md` |
| Namespace capacity claims | field-mask body, duration not timestamp, separate state columns, 503, hold verbs gated on a capability, no affinity on a hold shape | `docs/namespace-claims.md` |
| Node and cluster capacity views | the binding marker copies the server's arithmetic, four separate ledger columns, `n/a` versus `-`, append-only simple columns, a degraded read is not a zero | `docs/cluster-capacity.md` |
| Placement query (`commandline/placement.py`) | a set that does not fit is a successful answer with `fits` false, per-shape nodes only for an administrator, `--affinity` pairs with `--shape` by position | `docs/placement-query.md` |
| Agent operation deadlines | three budgets kept apart, `is not None` rather than truthiness, one poller | `--help` on `instance execute` / `upload` / `download` |
| Artifact uploads (`apiclient.py`, `util.py`) | `artifact_type` is gated on the capability because an undeclared body key is a server side TypeError | docstring on `_artifact_type_body()` |
| The mode on `instance upload` (`commandline/instance.py`) | a decimal string, not the integer it was and not the octal a reader expects | `--help` on `instance upload` |
| Booleans in long form specs (`util.py`) | one shared reader keyed on the server's spellings, an unknown one refused rather than forwarded, case sensitivity kept | `--help` on `instance create` / `add-interface` |
| CLI refusals (`commandline/instance.py`) | every refusal raises rather than printing and returning, which exits 0; one shared key=value reader for the three long form specs; a test asserts the exit code, not only the message | `docs/code-invariants.md` |
| Agent operation dependencies | `depends_on` versus `runs_after`, a gate that raises, `await_seconds=0` as the submission idiom | docstrings on `agent_dependency()` and `await_agent_chain()` |
| Transient capacity retry | the body marker is the whole gate, two non-redundant bounds | `docs/transient-capacity-retry.md` |
| Human login and the credential cache | modes from the constants applied before the first write, whole-token capability match, where the cache sits in precedence | `docs/human-login.md` |
| Rendering cluster-supplied fields (`util.py`, `commandline/namespace.py`, `commandline/auth.py`) | two escaping spellings that are not interchangeable and live in `util.py`, three classes of character not two, every field including the numeric ones, no cluster text in an error message, every JSON branch prints | `docs/namespace-keys.md`, `docs/human-login.md` |

## Code Conventions

- Python >= 3.7 compatibility (conservative for broad client support)
- Use `importlib.metadata` for entry points, with the
  `importlib-metadata` backport below 3.9. The API differs by version
  as well: `entry_points().select(group=...)` on 3.10 and above,
  `entry_points().get(group, [])` below it
- Single quotes for strings, double quotes for docstrings
- Max line length: 120 characters
- A source file over 1,500 lines is listed in
  `tools/source-size-baseline` and may not grow past its entry:
  raise the entry in the same change and say why in the pull
  request description. A comment block over 15 lines is ratcheted the
  same way, in `tools/comment-block-baseline`. See `docs/development.md`
- Trim trailing whitespace

## Testing

Unit tests use `testtools` and `stestr`. Run with:

```bash
stestr run                    # all tests
stestr run test_pattern       # specific tests
tox -epy3                     # via tox
```

## When Making Changes

- Ensure changes work with Python >= 3.7
- Run `tox -eflake8` to check style
- Run `stestr run` to verify tests pass
- Changes merge to `develop` through the merge queue, never around it:
  a release tag is only accepted on a commit whose queue run passed. A
  new `functional-tests.yml` job goes in the `needs:` of "Can enqueue"
  and "Can merge". A new job in a workflow with a `pull_request` or
  `issue_comment` trigger also needs an entry in
  `.github/fork-exposure.json`. See `docs/development.md`.
- Document user-visible changes in `docs/`, which is where a human
  benefits from them too. Update this file only when a *convention*
  changes, and `ARCHITECTURE.md` only when the *shape of the system*
  does; both are a summary and an index into `docs/`, and both are
  loaded into every session, so a change here costs context on every
  task
