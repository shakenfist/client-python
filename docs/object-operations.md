# Pending operations on an object

Most changes to an instance, network or artifact are carried out by
cluster operations which run after the API call that asked for them has
returned. The server can tell you which of those operations target an
object, and whether any of them are still pending. The client exposes
both.

## Listing the operations targeting an object

```python
ops = client.get_instance_clusteroperations(instance_ref)
ops = client.get_network_clusteroperations(network_ref)
ops = client.get_artifact_clusteroperations(artifact_ref)
```

Each returns a list of operations, newest first. By default the list
holds only operations which are still queued, in preflight or
executing; pass `all=True` to include finished operations which the
server has not yet removed. Pass `namespace=` to look up an object in
another namespace, as the matching `get_*` call does.

Every entry carries an `observational` flag. An observational operation
only reads the object, such as a checksum verification or a billing
sweep, and never changes it. A caller deciding whether an object is
busy should ignore those entries.

Each method needs its server capability (`instance-clusteroperations`,
`network-clusteroperations` or `artifact-clusteroperations`) and
raises `IncapableException` against a server which lacks it.

The older `list_cluster_operations_for_target(target_object_type,
target_uuid)` lists the same operations through
`GET /clusteroperations`, for any object type, but only by UUID, with
no namespace argument, and with finished operations always included.
For an instance, network or artifact, prefer the per-object
methods: they take a name or UUID, accept a namespace, and default to
the operations which are still pending.

## Waiting for an object to settle

The views returned by `get_instance()`, `get_network()` and
`get_artifact()` carry `has_pending_operations`, which is true while any
operation which changes the object is queued, in preflight or executing.
Observational operations never make it true. The server also reports
true when it cannot tell, so a database outage reads as busy rather than
idle.

To wait for an object to settle:

```python
view = client.await_no_pending_operations('instance', instance_ref)
```

`object_type` is `instance`, `network` or `artifact`. The call polls the
object's view every `interval` seconds (default 1) until
`has_pending_operations` is false, and returns that view.

- `timeout` defaults to the client's async deadline, set by
  `async_strategy`. A negative timeout returns the current view without
  waiting; zero raises as soon as the deadline has passed, normally after
  one check, if the object is pending.
- It raises `TimeoutException` if the object is still pending when the
  timeout elapses, and `ResourceNotFoundException` if the object is
  deleted while it waits. That refusal comes from the view's `state`
  rather than from a 404: a lookup by UUID does not filter on state, so
  the server answers 200 with `state: deleted` and no pending
  operations until the cleaner hard deletes the object an hour later.
  An object in `delete-wait` is not gone -- its teardown may be the
  work you are waiting out -- so that state comes back as a view like
  any other.
- It needs the `object-pending-operations` capability, and raises
  `IncapableException` without it, or if a view does not report the
  field at all.

The field is meant for waiting on one object. On a list of objects, a
server-side problem makes every entry report pending at once.
