Python REST API client for Shaken Fist
======================================

This is a python REST API client and command line client for the minimal
cloud [Shaken Fist](https://github.com/shakenfist/shakenfist).

The library is a complete interface to the Shaken Fist HTTP API.

## Installation

```bash
pip install shakenfist-client
```

Add the `vdi` extra if you want graphical instance consoles to open
seamlessly through the Kerbside SPICE proxy:

```bash
pip install shakenfist-client[vdi]
```

## Usage

```bash
sf-client instance list
sf-client instance show <ref>
sf-client instance vdiconsole <ref>
```

The client reads its credentials from the environment
(`SHAKENFIST_NAMESPACE`, `SHAKENFIST_KEY`, `SHAKENFIST_API_URL`), from
the cache `sf-client login` writes, from `~/.shakenfist`, or from
`/etc/sf/shakenfist.json`.

```bash
sf-client login
```

logs in through an identity provider the cluster trusts, where an
operator has configured one.

## Documentation

<!-- These links are absolute, and stay absolute. README.md is the
     package's long description on PyPI, where a relative link resolves
     against pypi.org and 404s. They point at develop because that is
     where the documentation this release's README describes is
     maintained. -->

- [VDI console access](https://github.com/shakenfist/client-python/blob/develop/docs/vdi-console.md)
  -- graphical consoles, the Kerbside proxy and direct paths, and viewer
  selection
- [Namespace capacity claims](https://github.com/shakenfist/client-python/blob/develop/docs/namespace-claims.md)
  -- claiming aggregate cluster capacity for a namespace, the two claim
  states, and what each refusal means
- [Logging in as a person](https://github.com/shakenfist/client-python/blob/develop/docs/human-login.md)
  -- the two interactive login flows, where the credentials they mint are
  cached, and what that cache outranks
- [Reading a namespace key's metadata](https://github.com/shakenfist/client-python/blob/develop/docs/namespace-keys.md)
  -- a key's expiry, scopes and provenance, who is served which fields,
  and the capability the reads are gated on
- [Cluster capacity](https://github.com/shakenfist/client-python/blob/develop/docs/cluster-capacity.md)
  -- reading what each hypervisor has committed and measured, which figure
  the scheduler admits against, and namespace and claim events
- [The placement query](https://github.com/shakenfist/client-python/blob/develop/docs/placement-query.md)
  -- asking whether a set of instance shapes would fit now, without
  creating or reserving anything
- [Waiting out a transient capacity refusal](https://github.com/shakenfist/client-python/blob/develop/docs/transient-capacity-retry.md)
  -- how the server marks a capacity refusal it expects to pass, and the
  opt-in client retry which waits for it
- [Pending operations on an object](https://github.com/shakenfist/client-python/blob/develop/docs/object-operations.md)
  -- listing the cluster operations targeting an instance, network or
  artifact, and waiting for one to settle
- [Merging and releasing](https://github.com/shakenfist/client-python/blob/develop/docs/development.md)
  -- what CI runs, merging through the merge queue, and how a release is
  gated on CI
- [Why the code is the way it is](https://github.com/shakenfist/client-python/blob/develop/docs/code-invariants.md)
  -- the invariants in the client which read as tidy-up targets and are
  not, and what breaks when each one goes
- [ARCHITECTURE.md](https://github.com/shakenfist/client-python/blob/develop/ARCHITECTURE.md) -- project structure and key components
- [AGENTS.md](https://github.com/shakenfist/client-python/blob/develop/AGENTS.md) -- guide for AI agents working on this codebase
- [RELEASE-SETUP.md](https://github.com/shakenfist/client-python/blob/develop/RELEASE-SETUP.md) -- one-time release infrastructure setup
- [SECURITY.md](https://github.com/shakenfist/client-python/blob/develop/SECURITY.md) -- how to report a vulnerability privately, and what is in scope for this client
