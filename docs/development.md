# Merging and releasing

How a change to the client gets tested, merged to `develop`, and
released to PyPI. The one-time release infrastructure setup is in
[RELEASE-SETUP.md](https://github.com/shakenfist/client-python/blob/develop/RELEASE-SETUP.md).

## Continuous integration

`functional-tests.yml` is the CI workflow that merges and releases
depend on. It runs on pull requests, on merge queue entries, and when
dispatched (a "please retest" comment dispatches it through
`pr-retest.yml`). Its jobs:

| Job | What it does |
|-----|--------------|
| Check paths | Decides whether the change touches anything outside `docs/` and `mkdocs.yml`. A documentation-only change skips the two jobs below. |
| `sanity_checks` | flake8 on the changed files, an install of the requirements, and the unit tests (`tox -epy3`). |
| Smoke cluster | Deploys a single-node Shaken Fist cluster with this change's client and the server from shakenfist `develop`, through `smoke-cluster.yml` in shakenfist/actions, and runs the smoke suite against it. |
| Source size ratchet | Checks every source file against `tools/source-size-baseline`, so a file that is already over 1,500 lines cannot grow without the change saying so, and fails when a comment block over 15 lines grows or is added without raising its entry in `tools/comment-block-baseline` (files in `tools/comment-block-exclude` are not measured). See [below](#source-size). |
| Automated reviewer | Reviews the pull request once the sanity checks pass. Pull requests only, and advisory. |
| Can enqueue, Can merge | The checks the merge queue requires, described below. |

Documentation-only changes are filtered by a job rather than by
`paths-ignore`, so that the workflow always reports: a required check
in a workflow that never ran would block the merge forever.

## Fork pull requests

[MERGE-TEMPLATE.md](https://github.com/shakenfist/client-python/blob/develop/MERGE-TEMPLATE.md)
is the process for reviewing and merging one, and its Step 7 is what
this section is read for. What follows says what approving a fork's
run releases; that step says what to read first.

**A pull request from a fork runs none of its workflows until a
maintainer approves it.** This repository sets the Actions
contributor-approval policy to `all_external_contributors`, not the
default that covers first-time contributors only, so the gate does not
lapse once somebody has had one trivial change merged. It applies per run rather than per
contributor: approving a run on a benign commit confers nothing on the
next commit pushed to the same branch.

What that approval buys is worth stating plainly, because clicking it
is not a formality. The runs exist from the moment the pull request is
opened -- they are created and held at `action_required` rather than
never created -- and releasing one starts the fork's branch on this
fleet's self-hosted runners, which hold the key that reaches every
node in the CI mesh. Most of the jobs here execute what the branch
supplies: `sanity_checks` takes its dependencies and commands from the
branch's `tox.ini` and runs its test modules, `agent-context` builds
pre-commit hook environments from the branch's
`.pre-commit-config.yaml`, and `gitleaks` runs
`tools/gitleaks-scan.sh` out of the checkout. So approving a run is
deciding to execute that contributor's code on our own
infrastructure. Read the diff first.

Two jobs do not benefit from that decision, because they refuse a
fork outright: the source size ratchet and the CodeQL `analyze` job
each carry a job-level condition that is false when the head repository
is not this one, so both skip on a fork's pull request however the
approval went -- approving the run releases them to skip, not to run. Those guards are about those two jobs, not about the
repository's posture -- this repository relies on approval, and a
guard is the exception rather than the rule a new job inherits.

The approval gate covers `pull_request` runs. It does not hold
`issue_comment` runs, which execute in the base repository from the
base branch's workflow file: a fork contributor commenting on their own
pull request starts `trigger-retest` (`pr-retest.yml`) and
`trigger-re-review` (`pr-re-review.yml`) with no approval step. Neither
checks out branch content, and `pr-bot-trigger` refuses a fork pull
request before the `retest` and `re-review` jobs run; that refusal,
not approval, is what stands in front of them.

`.github/fork-posture.json` states that posture for the fleet audit.
It is a declaration, not an export of the repository's Actions
settings, so it is not evidence that the policy is still set.
`.github/fork-exposure.json` says what each self-hosted job a fork can
reach does with the branch, including jobs that call a reusable
workflow, and including those that a fork's pull request skips. Keys
are `<workflow file>:<job id>`, and every job in a workflow with a
`pull_request` or `issue_comment` trigger needs one: a job added to
such a workflow needs an entry there; if it executes
the branch, the approval gate above is the whole of what stands in
front of it. Each entry's `exposure` is one of a closed set of three,
so a new entry picks one rather than inventing a fourth:

| Value | Meaning |
|-------|---------|
| `NO_CHECKOUT` | No branch content reaches the runner. |
| `READS_PR_CODE` | Branch content is on the runner, but nothing from it is executed. |
| `RUNS_PR_CODE` | The branch chooses what executes. |

## Source size

A file that is already too long rarely got there in one pull request.
It grows a few dozen lines at a time, each landing reviewed on its own
merits, and none of them is the one that made it large, so a review
scoped to a diff never sees it. `tools/source-size-ratchet.py` closes
that gap: every source file longer than 1,500 lines -- the length at
which a file wants a stated reason to stay whole -- is listed in
`tools/source-size-baseline` with its current length.

A listed file may stay that long for ever. It may not grow, and no new
file may cross the line, unless the change that does it also raises
that file's entry by hand, which is a one-line diff a reviewer cannot
scroll past. The reason for the growth goes in the pull request
description, not in the baseline, because the tool rewrites that
file's comments away. Nothing here asks anyone to split a listed file:
the baseline is a starting point rather than an endorsement, and
splitting at a line number rather than at a seam is worse than the
long file.

Shrinking needs no edit. An entry higher than its file is not a
failure, and `python3 -I tools/source-size-ratchet.py --update` lowers
entries and drops files that fell under the threshold. It never raises
an entry, because that is the reviewable decision.

The check runs as a pre-commit hook and as the "Source size ratchet"
job in `functional-tests.yml`, which is what gates a merge and a
branch pushed with `--no-verify`. It measures the whole tree rather
than the diff, so an entry raised on a branch can be stale by the time
the queue runs: if another change grows the same file first, re-run
the tool after rebasing.

`tools/source-size-ratchet.py` is a byte-for-byte copy of
`templates/source-size-ratchet/source-size-ratchet.py` in
shakenfist/development, and the 1,500-line threshold is a constant in
it rather than a flag so that one review of the template is a review
of every copy. Change it there and re-sync, rather than editing this
copy.

The same script also ratchets runs of line comments longer than 15
lines, as a per-file total and longest block, against
`tools/comment-block-baseline`. That half is enforced here: lengthening
a block, or adding one, fails the check until the file's entry is raised
by hand, with the reason in the pull request description. A change that
adds no comment line can fail too, because deleting the code between two
blocks merges them into one. Files whose comments are not this
repository's to change -- the verbatim copies of shakenfist/development
templates -- are listed in `tools/comment-block-exclude` and not
measured, because an entry for them would fail every re-sync that
lengthened one. A copy edited away from its template belongs in the
baseline instead. The comment baseline was written the same way, from
the tree as it stood on adoption; `--update` lowers an entry after a
block is shortened. `--report` lists the oversize blocks without
reading any baseline.

## Merging

Pull requests merge through a merge queue on `develop`, not with the
merge button directly. A pull request can be queued once its "Can
enqueue" check passes. The queue then runs `functional-tests.yml`
again on the commit it is about to merge, smoke cluster included, and
merges only when "Can merge" passes. That second run is the one a
release counts (see below), so a change merged around the queue, by an
administrator bypassing it, cannot be released until a later commit has
gone through the queue.

"Can enqueue" and "Can merge" each require every other job in the
workflow to succeed. There are two exceptions. A documentation-only
change skips the sanity checks and the smoke cluster, which both gates
then count as passed. And a pull request from a fork skips the source
size ratchet, which only "Can enqueue" counts as passed: the ratchet
runs a script from the checkout, so it is fork-guarded (one of the two
exceptions to the approval posture [above](#fork-pull-requests)), and
on the queue the event is `merge_group` rather than `pull_request`, so
the job runs there and "Can merge" has no reason to forgive it. A new
job in `functional-tests.yml` belongs in the `needs:` of both.

The queue builds one entry at a time (`max_entries_to_build: 1` in the
`develop` ruleset). The workflow's concurrency groups depend on that:
a queue run shares a group with whatever the queue builds next, so
that a superseded run is cancelled and gives back its runner and its
smoke cluster on the shared under-cloud. Raising the setting would make
each entry cancel the one ahead of it, so revisit those groups first.

## Releasing

Pushing a `v*` tag triggers `release.yml`. Its jobs, in order:

1. `ci-gate` checks that `functional-tests.yml` succeeded on the tagged
   commit, in its merge queue run. A run started by hand, as
   `pr-retest.yml` does with `workflow_dispatch`, does not count. A
   queue run that fails, flaky or not, ejects its entry, so the commit
   it built never reaches `develop` and re-running that run cannot make
   any tag pass: re-queue the pull request and tag the commit that
   merges. Re-running a queue run helps only when the tagged commit's
   run was re-run after it merged and that later attempt failed,
   because the gate judges each run at its latest attempt; then use
   "Re-run failed jobs" on it. "Re-run all jobs" also works, because Check
   paths compares against the `develop` commit recorded in the run's
   event payload rather than the branch, which by then already
   contains the queued commit. How the gate decides is documented with the
   action, as
   [`require-ci-success`](https://github.com/shakenfist/actions/blob/main/docs/actions.md#require-ci-success).
   It has no override.
2. `build` builds the sdist and wheel, then runs `twine check` and
   [`check-dist`](https://github.com/shakenfist/actions/blob/main/docs/actions.md#check-dist),
   which fails if the wheel ships a test directory. It runs only if
   the gate passed.
3. The publishing jobs wait for approval in the `release` environment,
   re-sign the tag with gitsign, and publish to PyPI with attestations.

So tag a commit that is on `develop` and went through the merge queue,
and wait for its `functional-tests.yml` run to finish first. Releases
are cut from `develop` only. The gate counts CI only on the default
branch's first-parent history, so a commit on a `v*-releases`
maintenance branch cannot pass it, with or without a queue on that
branch, until `require-ci-success` learns about such branches. A gate
failure means nothing was signed or published, so every failure is
recoverable: the template's
[recovery table](https://github.com/shakenfist/development/blob/main/templates/release-automation/README.md#recovering-from-a-gate-failure)
says what to do for each cause, which is usually moving the tag or
re-running CI and then the `ci-gate` job.

Running `release.yml` by hand with `workflow_dispatch` skips the gate
and the publishing jobs, and only builds and checks the packages.

The version comes from the tag through setuptools_scm.

## What the wheel ships

The wheel holds the `shakenfist_client` package and nothing else: the
unit tests in `shakenfist_client/tests/` run from the checkout and are
excluded. `pyproject.toml` sets `include-package-data = false`, because
otherwise setuptools_scm offers every tracked file to the wheel as data
and the excluded tests come straight back. The package reads no data
files at runtime; if that changes, declare them under
`[tool.setuptools.package-data]`, or they will not ship.
