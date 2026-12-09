# Security policy

## Reporting a vulnerability

Please report security vulnerabilities privately, through GitHub's
private vulnerability reporting:

<https://github.com/shakenfist/client-python/security/advisories/new>

The same form is behind the **Report a vulnerability** button on the
repository's **Security** tab. Please do not report a vulnerability in
a public issue, pull request or discussion: those are visible to
everyone the moment they are posted.

A useful report says:

* which release, version or commit you found the problem in;
* what the problem is, and what an attacker could do with it;
* how to reproduce it, as precisely as you can;
* whether anyone else knows about it, and whether you intend to
  publish it yourself; and
* how you would like to be credited, if at all.

If you are not sure whether something is a security problem, report it
privately anyway. We would much rather close a private report than
find a vulnerability described in a public issue.

This policy covers the code in this repository. It does not cover
deployments of that code run by other people: a problem specific to
one of those belongs with whoever operates it.

## What happens next

Shaken Fist is a small project maintained by volunteers, so these are
best-effort commitments rather than guarantees. They are the ones we
work to:

* We will acknowledge your report within five business days.
* Within 14 days of the report we will tell you whether we consider it
  a vulnerability, and how severe we think it is.
* We will keep you informed while we work on a fix, and may ask you to
  help confirm that it works.
* We will develop the fix in private, then publish the fix, a release
  carrying it and a GitHub security advisory together. We request a
  CVE identifier through GitHub for each advisory we publish.
* We will credit you in the advisory, unless you ask us not to.

We follow coordinated disclosure, with a default embargo of 90 days
from the report. If a fix is ready sooner we will publish sooner. If a
fix needs longer, we will tell you before the 90 days are up and agree
a new date with you. If a vulnerability is being actively exploited,
or is already public, we may publish before the embargo ends, and will
tell you first.

If you have heard nothing after five business days, please open a
public issue saying that you have sent a private report and would like
someone to look at it. Say only that a report exists, not what it is
about.

Published advisories are listed at
<https://github.com/shakenfist/client-python/security/advisories>.

<!-- per-repository section: begin -->
## Supported versions

| Version | Supported |
|---------|-----------|
| The latest release series, as listed on the [releases page](https://github.com/shakenfist/client-python/releases) | Yes |
| `develop` | Yes |
| Older release series | No: please upgrade |

Fixes land on `develop` first, and ship in a release of the latest
series to PyPI as `shakenfist-client`.

## Scope

This repository is a client: a Python library and the `sf-client`
command line tool, both of which run on the caller's own machine, hold
that caller's credentials and talk to a cluster they do not control. A
vulnerability here is therefore something that leaks those credentials,
or that lets a cluster's answer do more to the machine running the
client than print. For example:

* a credential reaching somewhere another local user or a log can read
  it -- a command line other processes can see, an environment
  variable, a file not created `0o600`, or debug or error output.
  Which credentials those are, and where the client keeps them, is in
  [docs/human-login.md](https://github.com/shakenfist/client-python/blob/develop/docs/human-login.md)
  and
  [docs/namespace-keys.md](https://github.com/shakenfist/client-python/blob/develop/docs/namespace-keys.md);
* a login flow letting something other than the person logging in
  collect the code or the token: the loopback redirect of the
  authorization code flow, or the device flow's polling;
* cluster-supplied data reaching the terminal, the shell or a launched
  viewer unexamined, so a cluster -- or whoever has compromised one --
  chooses what the client's machine renders or runs; and
* the client sending authority the caller did not ask it to send, such
  as acting in a namespace other than the one named.

These are not vulnerabilities in this repository:

* a trust boundary the *cluster* is supposed to enforce: a caller
  reaching another namespace's objects, a token honoured after its key
  was revoked, or a secret served in an API response. Those are
  Shaken Fist's, and belong in
  [its own policy](https://github.com/shakenfist/shakenfist/security/policy)
  even when the client is how you found them;
* anything that needs the ability to run code as the user, or to write
  the user's own credentials file: the client trusts the account it
  runs as, and a caller who can do either already has the credentials;
* a vulnerability in a dependency, or in the SPICE viewer the `vdi`
  extra launches, unless this client's use of it is the cause. Please
  report those to the project that owns the code; and
* a cluster or identity provider an operator has deployed without
  usable TLS. The client refuses what Python's certificate verification
  refuses, and there is no option here to turn that off.
<!-- per-repository section: end -->
