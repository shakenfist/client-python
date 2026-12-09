# Namespace capacity claims

A capacity claim is a namespace's declaration of how much aggregate
cluster capacity it expects to hold at once. The cluster accounts the
namespace's placements against the claim, and will not promise capacity
it does not have -- so creating or growing a claim can be refused when
the cluster is full.

Claims are administered with `sf-client namespace claim`, and are
cluster administrator operations.

> **Exceeding a claim is refused, not merely recorded.** A placement
> which would take the namespace past its claim is refused, and the
> refusal names the dimension the claim ran out of. Treat a claim as a
> limit on what the namespace can place, as well as the cluster's record
> of what it asked to be able to hold.

## Creating a claim

```bash
sf-client namespace claim create ci \
    --cpus 40 --memory-mb 81920 --disk-gb 2000 --expires-in 86400
```

All four options are required, and the command prints the new claim's
UUID.

A namespace holds at most one active claim. Asking for a second is
refused with a conflict, even if the request would otherwise have fit --
delete the existing claim first.

### The expiry is a duration, not a time

`--expires-in` is seconds from now, not a timestamp, and that is
deliberate. The expiry is computed from the cluster's clock, which is
the only clock the expiry sweep ever compares against. Converting a
local time into a duration on your workstation would fold your clock
skew into the answer, producing a claim that expires at a different
moment than you asked for -- intermittently, and only on machines whose
clock has drifted.

There is no way to create a claim that never expires. This is the
server's constraint, not the CLI's.

## Reading claims

```bash
sf-client namespace claim list ci
sf-client namespace claim show ci <claim-uuid>
```

Both views report **two** separate states, and they answer different
questions:

| Field | Question it answers | Values |
| --- | --- | --- |
| `state` | Does the claim object exist? | `created`, `deleted` |
| `coverage_state` | Is the claim currently covering placements? | `active`, `expired` |

An expired claim reads as `state: created, coverage_state: expired`. It
still has a row, it is no longer covering anything, and **it does not go
away on its own** -- an operator has to delete it. That combination is
the only thing that explains why a namespace's placements stopped being
charged to a claim, which is why the CLI never collapses the two fields
into a single status column.

`show` also prints `peak_used_cpus`, `peak_used_memory_mb` and
`peak_used_disk_gb` after the matching `used_*` line. Each is the largest
value that counter has reached while the claim has existed, and nothing
lowers it: releasing an instance drops `used_*` but not the peak. That is
what lets you ask what a namespace actually held after the instances that
held it have gone. A peak the server did not send at all (an older
server) shows `n/a`, and one it sent with no value shows `-`.

```
used_cpus          : 12
peak_used_cpus     : 30
```

The list view also shows the drawdown in each dimension as `used /
limit`, so `12 / 40` is twelve of forty claimed vCPUs placed.

### Every namespace's claims

```bash
sf-client namespace claim list --all
sf-client namespace claim list --all --coverage expired
```

`--all` lists the claims of every namespace in the cluster, with a
`namespace` column ahead of the usual ones. `state` and `coverage`
stay separate columns here too. Give exactly one of a namespace and
`--all`; giving both, or neither, is a usage error. This is real output
(from the fixture the tests use; expiry times are local):

```
+-----------+--------------------------------------+---------+----------+---------+---------------+------------+---------------------+
| namespace |                 uuid                 |  state  | coverage |   cpus  |   memory mb   |  disk gb   |       expires       |
+-----------+--------------------------------------+---------+----------+---------+---------------+------------+---------------------+
|     ci    | 00000000-0000-4000-8000-000000000193 | created |  active  | 12 / 40 | 24576 / 81920 | 600 / 2000 | 2026-11-01 11:00:00 |
|     ci    | 00000000-0000-4000-8000-000000000194 | deleted |  active  |  0 / 8  |   0 / 16384   |  0 / 200   |                     |
|   batch   | 00000000-0000-4000-8000-000000000195 | created | expired  |  0 / 16 |   0 / 32768   |  0 / 500   | 2026-10-21 11:00:00 |
+-----------+--------------------------------------+---------+----------+---------+---------------+------------+---------------------+
```

`--coverage active` or `--coverage expired` narrows the `--all`
listing, and the filtering is done by the server. `--coverage expired`
is the quick way to find claims which no longer cover anything and are
waiting to be deleted by hand. A single namespace's listing cannot be
filtered: the server always returns every claim it holds, so
`--coverage` without `--all` is refused as a usage error.

`--all` needs a server which advertises the `cluster-claims`
capability. Against an older one it prints the client's refusal and
exits 1.

## Reading a claim's history

```bash
sf-client namespace events ci
sf-client namespace claim events ci <claim-uuid>
```

A claim's own events are removed with the claim, so only the namespace's
events show what its capacity did across claims, and a claim's deletion
is recorded there. Read `namespace events` when calibrating the next
claim. See [cluster-capacity.md](cluster-capacity.md) for both commands
and for `sf-client node capacity`, which shows the node side of the same
ledger.

## Changing a claim

```bash
# Re-date a claim without touching its limits.
sf-client namespace claim update ci <claim-uuid> --expires-in 86400

# Grow one dimension, leaving the others alone.
sf-client namespace claim update ci <claim-uuid> --cpus 48
```

**Only the dimensions you name are changed.** The server reads the
request body as a field mask, so an update that names only an expiry is
a re-date and nothing more. Do not read a claim and send all four values
back: that turns a re-date into a resize, and races whatever else is
moving the claim.

A claim cannot be shrunk below what it is already using, and an expired
claim cannot be changed at all -- delete it and create a new one.

## Deleting a claim

```bash
sf-client namespace claim delete ci <claim-uuid>
```

The claim's capacity returns to the cluster immediately. Deletion is not
a soft delete: the row is removed, and the command returns the claim as
it was immediately before it went.

## Holding room for a shape

A hold is room booked inside a claim, on a particular node, for one
instance of a stated shape. The point is that a later create of that
shape has somewhere to go which no other placement can take first: the
room is charged to the node when the hold is booked, not when the
instance arrives.

```bash
# Book room for three instances of one shape and one of another.
sf-client namespace claim hold book ci <claim-uuid> \
    --shape 'cpus=4,memory=8192,disk=200,count=3' \
    --shape 'cpus=16,memory=65536,disk=500'

sf-client namespace claim hold list ci <claim-uuid>
sf-client namespace claim hold release ci <claim-uuid> <hold-uuid>

# Create an instance into one of the holds.
sf-client instance create big 4 8192 --namespace ci --hold <hold-uuid> ...
```

A shape is a comma separated `key=value` list: `cpus` (vCPUs), `memory`
(megabytes), `disk` (gigabytes, already summed) and `count` (how many of
that shape, defaulting to one). The units are the claim's own, so a shape
and a limit are denominated the same way in one command. A `count` is
expanded into that many identical holds, because a hold is one slot for
one shape.

Booking is all or nothing: if the claim or the cluster cannot take the
whole set, nothing is booked. Each shape is placed on the node the
scheduler would have chosen for it had it been a create. `hold list`
shows each hold's node, the node it was `displaced from` if it has lost
its node, and the `instance` which consumed it (empty if none has). A
hold with no node defends nothing, and the server never re-books it, so
whoever needs the room has to book it again.

`instance create --hold` places the instance on the node that hold is
booked on, taking the room booked there. This is not `--placement`,
which names a node to force: a hold is a booking the cluster made and
placed. Naming no hold is the ordinary case and does not mean no hold is
used, because a create consumes whichever of its namespace's holds fits
it best, if any.

All three hold operations are cluster administration, even though a hold
hangs off a namespace's claim: room booked for one namespace on a
particular node is room refused to every other one. A caller who is not
a cluster administrator is answered with a 401.

### A hold shape takes no affinity

A shape given to a placement query (see
[placement-query.md](placement-query.md)) may carry an affinity
document, and a shape given to `hold book` may not: the server refuses it
with a 400. A hold is booked on a node rather than against a rule, so
there is nowhere in the booking to keep a document, and the affinity a
create is filtered against is its own, evaluated when it consumes the
hold. Moving a shape from a placement query to a booking means dropping
that key.

Each of the three verbs needs a server which advertises the
`claim-shape-holds` capability, and so does `instance create` when it is
given `--hold`. Against an older server they print the client's refusal
and exit 1, rather than sending a create which would quietly place the
instance anywhere.

## What the refusals mean

Claims answer three refusal statuses, and telling them apart matters
because two of them are worth retrying and one is not.

| Status | Meaning | What to do |
| --- | --- | --- |
| 409 Conflict | The namespace already holds an active claim, the requested limit is below what the claim is already using, or the claim is no longer active | Change the request -- retrying it unchanged will fail the same way |
| 507 Insufficient Storage | The cluster does not have the capacity to promise this claim | Ask for less, or wait for capacity to be released |
| 503 Service Unavailable | The cluster capacity accounting has not been built yet, or the claim was being changed concurrently and the update gave up | Retry. Nothing about the request is wrong |

The `503` is the one to be careful about: it is a *transient* refusal,
and a caller that reads it as a durable one abandons a claim it could
have had a second later.

Note that an over-large claim against a namespace which already holds
one answers `409`, not `507` -- the "already holds a claim" check is
evaluated first. The `507` only appears for an over-large claim on a
namespace with no claim.

## Using the API directly

The `Client` class exposes the same verbs:

```python
from shakenfist_client import apiclient

c = apiclient.Client()
claim = c.create_namespace_claim('ci', 40, 81920, 2000, 86400)

c.get_namespace_claims('ci')
c.get_cluster_claims(coverage_state='expired')  # every namespace
c.get_namespace_claim('ci', claim['uuid'])
c.update_namespace_claim('ci', claim['uuid'], expires_in_seconds=86400)
c.delete_namespace_claim('ci', claim['uuid'])

shape = {'cpus': 4, 'memory': 8192, 'disk': 200, 'count': 3}
holds = c.book_namespace_claim_holds('ci', claim['uuid'], [shape])
c.get_namespace_claim_holds('ci', claim['uuid'])
c.release_namespace_claim_hold('ci', claim['uuid'], holds[0]['uuid'])
c.create_instance('big', 4, 8192, None, None, None, None,
                  namespace='ci', hold=holds[0]['uuid'])
```

`update_namespace_claim()` sends only the arguments you actually pass,
for the field mask reason above. Passing nothing sends an empty body,
which the server rejects -- the library will not guess at what you
meant.

A `503` raises `apiclient.ServiceUnavailableException`, so the retryable
refusals can be caught apart from durable ones:

```python
try:
    c.create_namespace_claim('ci', 40, 81920, 2000, 86400)
except apiclient.ServiceUnavailableException:
    ...  # transient, retry
except apiclient.InsufficientResourcesException:
    ...  # 507, the cluster is full
```

The client does not retry a `503` for you. Only the `406`
dependencies-not-ready case is retried internally, against the request
deadline.
