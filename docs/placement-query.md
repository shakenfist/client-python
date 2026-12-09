# Asking whether a set of instances would fit

Before creating a batch of instances, or booking room for them, you can
ask the cluster whether they would fit now. The answer is a dry run:
nothing is created, nothing is reserved and no capacity is held, so the
room the query found may be gone by the next request. For room that stays
yours, book a hold (see [namespace-claims.md](namespace-claims.md)).

```bash
sf-client placement check --shape 'cpus=4,memory=8192,disk=200,count=3'
sf-client placement check \
    --shape 'cpus=4,memory=8192,disk=200' \
    --shape 'cpus=16,memory=65536' \
    --affinity '{"require_without_tag": ["batch"]}' \
    --affinity null
```

The Python equivalent is `check_placement()`, which takes the list of
shapes as the API does:

```python
from shakenfist_client import apiclient

c = apiclient.Client()
answer = c.check_placement([
    {'cpus': 4, 'memory': 8192, 'disk': 200, 'count': 3},
    {'cpus': 16, 'memory': 65536,
     'affinity': {'require_without_tag': ['batch']}},
])
if not answer['fits']:
    print('refused at', answer['stage'], 'shape', answer['shape'])
```

Both need a server which advertises the `placement-query` capability.
Against an older one they refuse in the client's own words, and the
command exits 1.

## Shapes

A shape describes one instance you are thinking of creating, as a comma
separated `key=value` list: `cpus` (vCPUs), `memory` (megabytes), `disk`
(gigabytes, already summed) and `count` (how many of this shape,
defaulting to one). Give `--shape` once per shape. The command parses the
list and sends integers, and checks nothing else: whether a shape is too
large, or makes sense at all, is the server's to say.

From Python, a shape may also carry `disk_spec`, the disk list an
instance create takes, which the server sums. It is an alternative to
`disk`, and sending both is refused.

The set is answered as a set. Each shape is placed, and charged to the
node it would land on, before the next is considered, so a set is never
told that two of its members fit in one node's worth of room. Placement
is all or nothing.

## Affinity

A placement query is answered against the create's own policy, so a shape
may carry an affinity document, which is a JSON object whose keys are the
constraint names `require_with_tag`, `require_without_tag`,
`prefer_with_tag` and `prefer_without_tag`, each taking a list of tags.

On the command line each `--affinity` belongs to the `--shape` in the
**same position**: give either no `--affinity`, or exactly one per
`--shape`, using `null` for a shape which has none. A count which differs
is refused rather than paired up, because attaching an affinity to the
wrong shape, or dropping one, would answer a different question from the
one asked.

A hold shape takes no affinity, which is the one difference between the
two vocabularies. See [namespace-claims.md](namespace-claims.md) for why.

## Reading the answer

The answer always carries `fits`, and two things about it catch callers
out.

**A set which does not fit is a successful query.** The server answers
`fits: false` with a 200, together with the pipeline `stage` which
refused and the index of the `shape` being walked, rather than a 507, so
that "the cluster is full" can be told from "the query failed". The
Python call returns it instead of raising, and the command prints it and
**exits zero**. A script must read `fits`, not the exit status. The index
counts shapes in request order after expansion, so a shape with a `count`
of three takes three consecutive indexes.

**The per-shape detail is only sent to a cluster administrator.** An
administrator's successful answer also carries `shapes`: for each shape,
the node it would land on and the ordered candidates it was chosen from,
that node first. Every other caller is answered for the set only, so a
caller must not require that key. The command prints the per-shape table
when the key arrived and leaves it out when it did not, rather than
guessing at what the server would have said.

```
+-------+-------+
| item  | value |
+-------+-------+
| fits  | True  |
+-------+-------+
```

JSON output is the server's answer unchanged.
