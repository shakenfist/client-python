import datetime
import json
import sys
import time

import click
from prettytable import PrettyTable

from shakenfist_client import util
from shakenfist_client.apiclient import IncapableException


def longest_str(d):
    if not d:
        return 0
    return max(len(k) for k in d)


# Everything this command group prints about a namespace, its keys, its
# events and its claims comes from the cluster, and none of it is prose:
# each is a set of fields printed one per line, one per comma separated
# row, or one per table cell. So every one of them goes through
# util.field(), which says why. The local name is kept because it is
# used at forty call sites and reads as part of the rendering, but it is
# the shared function and not a copy of it -- a wrapper with a rationale
# of its own is how the two command groups would drift apart again.
_field = util.field


@click.group(help='Namespace commands')
def namespace():
    pass


def _get_namespaces(ctx, args, incomplete):
    choices = util.get_client(ctx).get_namespaces()
    return [arg for arg in choices if arg.startswith(incomplete)]


@namespace.command(name='list', help='List namespaces')
@click.pass_context
def namespace_list(ctx):
    namespaces = list(ctx.obj['CLIENT'].get_namespaces())

    if ctx.obj['OUTPUT'] == 'pretty':
        x = PrettyTable()
        x.field_names = ['name', 'state', 'trusted namespaces']
        for n in namespaces:
            x.add_row([_field(n['name']), _field(n['state']),
                       _field(' '.join(n['trust']['full']))])
        print(x)

    elif ctx.obj['OUTPUT'] == 'simple':
        print('name,state')
        for n in namespaces:
            print('{},{}'.format(_field(n['name']), _field(n['state'])))

    elif ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(namespaces, indent=4, sort_keys=True))


@namespace.command(name='create',
                   help=('Create a namespace.\n\n'
                         'NAMESPACE: The name of the namespace'))
@click.argument('namespace', type=click.STRING)
@click.pass_context
def namespace_create(ctx, namespace=None):
    ctx.obj['CLIENT'].create_namespace(namespace)


@namespace.command(name='delete',
                   help=('delete a namespace.\n\n'
                         'NAMESPACE: The name of the namespace'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.pass_context
def namespace_delete(ctx, namespace=None):
    ctx.obj['CLIENT'].delete_namespace(namespace)


def _key_expiry(key):
    """Render a key's expiry, which is a unix timestamp on the wire.

    The key is indexed directly, like a claim's expiry and for the same
    reason: a server which stopped sending it should fail the way any
    other missing field fails, rather than rendering a key as though it
    never expires. A null value is a different thing and does render
    empty. Both this field and the scopes are part of the capability
    this listing is gated on, so there is no older server to absorb.
    """
    if not key['expiry']:
        return ''
    stamp = str(datetime.datetime.fromtimestamp(key['expiry']))
    if key['expiry'] < time.time():
        # An expired key is the one an operator has to act on, so it says
        # so rather than leaving them to compare timestamps by eye.
        return '%s (expired)' % stamp
    return stamp


def _key_scopes(key):
    return _field(' '.join(key['scopes']))


def _key_provenance(key):
    """Render a key's provenance, which only a system caller is served.

    Absence is the caller's business rather than the key's, and the row
    only asks for this when the field arrived. An explicit null renders
    empty, so that it reads the way a null expiry does in the column
    beside it rather than as the word "null".
    """
    provenance = key.get('provenance')
    if provenance is None:
        return ''
    if isinstance(provenance, str):
        # Escaped, where the dict branch below does not need to be:
        # json.dumps() with ensure_ascii left at its default escapes
        # every character outside 0x20-0x7e, which is the whole of C0,
        # DEL and C1, so it renders a control character as an escape
        # sequence of printable characters. This branch returns whatever
        # the server sent and has no such encoder in front of it.
        # Provenance carries sub, jti and claims from an identity token,
        # so the furthest upstream of it is a semi-trusted provider. The
        # schema sends an object, which is why this is the branch
        # nothing exercises and the one worth being careful in.
        return _field(provenance)
    return json.dumps(provenance, sort_keys=True)


def _get_key_details(ctx, namespace):
    """Return per-key metadata, or None if the cluster cannot provide it."""
    try:
        return ctx.obj['CLIENT'].get_namespace_keys(namespace)
    except IncapableException:
        # The bare name list is still worth printing, so this is a
        # fallback rather than the error exit an explicit verb would
        # make of the same exception.
        return None


@namespace.command(name='show', help='Show a namespace')
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.pass_context
def namespace_show(ctx, namespace=None):
    ns = ctx.obj['CLIENT'].get_namespace(namespace)
    if not ns:
        print('Namespace not found')
        sys.exit(1)

    # Namespace.keys is only a list of names, so metadata needs a second call.
    # An older cluster cannot answer it, and we fall back to the names alone.
    key_details = _get_key_details(ctx, namespace)

    if ctx.obj['OUTPUT'] == 'json':
        if key_details is not None:
            ns = dict(ns)
            ns['key_details'] = key_details
        print(json.dumps(ns, indent=4, sort_keys=True))

    elif ctx.obj['OUTPUT'] == 'pretty':
        format_string = '%-14s: %s'
        for key in ['name', 'state']:
            print(format_string % (key, _field(ns[key])))
        print()

        # The detail list is authoritative where it was served at all, so
        # an empty one prints an empty table rather than falling back to
        # the namespace record's names. The fallback is for a cluster
        # which could not answer, which is the None case alone -- and the
        # machine readable branch below draws the same line.
        if key_details is not None:
            # Provenance is only served to callers in the system namespace, so
            # the column appears only when the server sent it.
            show_provenance = any('provenance' in k for k in key_details)
            headers = ['name', 'expiry', 'scopes']
            if show_provenance:
                headers.append('provenance')
            t = PrettyTable(headers)
            t.align = 'l'
            for k in key_details:
                row = [_field(k['key_name']), _key_expiry(k),
                       _key_scopes(k)]
                if show_provenance:
                    row.append(_key_provenance(k) if 'provenance' in k else '')
                t.add_row(row)
            print('Keys:')
            print(t)
            print()

        elif ns['keys']:
            format_string = '    %s'
            print('Key Names:')
            for key in ns['keys']:
                print(format_string % _field(key))
            print()

        if 'metadata' in ns and ns['metadata']:
            print('Metadata:')
            # Measured after escaping, so a stripped character cannot
            # shift the column the rest of the block is aligned to.
            # Metadata is the most attacker influenceable field here: it
            # is free-form text written by whoever can set it on the
            # namespace, rather than a name the cluster generated.
            metadata = [(_field(key), _field(ns['metadata'][key]))
                        for key in ns['metadata']]
            format_string = '    %-' + str(longest_str([k for k, _ in metadata])) + 's: %s'
            for key, value in metadata:
                print(format_string % (key, value))
            print()

        if 'trust' in ns and ns['trust']:
            print('Full trust:')
            format_string = '    %s'
            for key in ns['trust']['full']:
                print(format_string % _field(key))

    else:
        format_string = '%s:%s'
        for key in ['name', 'state']:
            print(format_string % (key, _field(ns[key])))
        print()

        print('keynames:')
        if key_details is not None:
            # Provenance is deliberately absent here. This output is comma
            # separated, and a serialised object contains commas of its own;
            # it is also served to some callers and not others, which would
            # make the number of columns depend on who is asking. Read it
            # with --output json instead.
            #
            # The expiry is the raw unix timestamp rather than the rendered
            # one the table shows: it cannot contain a separator, and a
            # script can compare it with the current time without parsing a
            # date. The columns are named for the same reason the metadata
            # block below names its own.
            print('keyname,name,expiry,scopes')
            for k in key_details:
                expiry = '' if not k['expiry'] else repr(k['expiry'])
                print(','.join(['keyname', _field(k['key_name']),
                                expiry, _key_scopes(k)]))
            if key_details:
                print()
        elif ns['keys']:
            for key in ns['keys']:
                print('keyname,%s' % _field(key))
            print()

        if 'metadata' in ns and ns['metadata']:
            print('metadata,key,value')
            for key in ns['metadata']:
                print('metadata,%s,%s'
                      % (_field(key), _field(ns['metadata'][key])))
            print()

        if 'trust' in ns and ns['trust']:
            for key in ns['trust']['full']:
                print('fulltrust,%s' % _field(key))


@namespace.command(name='clean',
                   help=('Clean (delete) namespace of all instances and networks'))
@click.option('--confirm',  is_flag=True)
@click.option('--namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.pass_context
def namespace_clean(ctx, confirm=False, namespace=None):
    if not confirm:
        print('You must be sure. Use option --confirm.')
        return

    ctx.obj['CLIENT'].delete_all_instances(namespace)
    ctx.obj['CLIENT'].delete_all_networks(namespace, clean_wait=True)
    ctx.obj['CLIENT'].delete_all_artifacts(namespace)


@namespace.command(name='add-key',
                   help=('add a key to a namespace.\n\n'
                         'NAMESPACE: The name of the namespace\n'
                         'KEY_NAME:  The unique name of the key\n'
                         'KEY:       The password for the namespace'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('keyname', type=click.STRING)
@click.argument('key', type=click.STRING)
@click.pass_context
def namespace_add_key(ctx, namespace=None, keyname=None, key=None):
    ctx.obj['CLIENT'].add_namespace_key(namespace, keyname, key)


@namespace.command(name='update-key',
                   help=('update a key already present in the namespace.\n\n'
                         'NAMESPACE: The name of the namespace\n'
                         'KEY_NAME:  The unique name of the key\n'
                         'KEY:       The new password for the namespace'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('keyname', type=click.STRING)
@click.argument('key', type=click.STRING)
@click.pass_context
def namespace_update_key(ctx, namespace=None, keyname=None, key=None):
    ctx.obj['CLIENT'].update_namespace_key(namespace, keyname, key)


@namespace.command(name='delete-key',
                   help=('delete a specific key from a namespace.\n\n'
                         'NAMESPACE: The name of the namespace\n'
                         'KEYNAME:   The name of the key'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('keyname', type=click.STRING)
@click.pass_context
def namespace_delete_key(ctx, namespace=None, keyname=None):
    ctx.obj['CLIENT'].delete_namespace_key(namespace, keyname)


@namespace.command(name='get-metadata', help='Get metadata items')
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.pass_context
def namespace_get_metadata(ctx, namespace=None):
    metadata = ctx.obj['CLIENT'].get_namespace_metadata(namespace)

    if ctx.obj['OUTPUT'] == 'json':
        # Printed, not returned. Click discards a command's return value
        # in standalone mode and main.py installs no result callback, so
        # returning it emitted nothing at all -- in the one verb the
        # escaping documentation sends a reader to, because metadata is
        # free-form text which may hold a comma the comma separated
        # modes cannot quote.
        print(json.dumps(metadata, indent=4, sort_keys=True))
        return

    format_string = '%-12s: %s'
    if ctx.obj['OUTPUT'] == 'simple':
        format_string = '%s:%s'
    for key in metadata:
        print(format_string % (_field(key), _field(metadata[key])))


@namespace.command(name='set-metadata', help='Set a metadata item')
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('key', type=click.STRING)
@click.argument('value', type=click.STRING)
@click.pass_context
def namespace_set_metadata(ctx, namespace=None, key=None, value=None):
    ctx.obj['CLIENT'].set_namespace_metadata_item(namespace, key, value)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@namespace.command(name='delete-metadata', help='Delete a metadata item')
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('key', type=click.STRING)
@click.pass_context
def namespace_delete_metadata(ctx, namespace=None, key=None):
    ctx.obj['CLIENT'].delete_namespace_metadata_item(namespace, key)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@namespace.command(name='add-trust',
                   help="""
Allow another namespace access to our resources.

\b
NAMESPACE:          The name of the namespace.
TRUSTED_NAMESPACE:  The name of the namespace to grant access to.
""")
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('trusted_namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.pass_context
def namespace_add_trust(ctx, namespace=None, trusted_namespace=None):
    out = ctx.obj['CLIENT'].add_namespace_trust(namespace, trusted_namespace)
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(out, indent=4, sort_keys=True))


@namespace.command(name='remove-trust',
                   help="""
Remove another namespace\'s access to this namespace.

\b
NAMESPACE:          The name of the namespace.
TRUSTED_NAMESPACE:  The name of the namespace to remove access from.
""")
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('trusted_namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.pass_context
def namespace_remove_trust(ctx, namespace=None, trusted_namespace=None):
    out = ctx.obj['CLIENT'].remove_namespace_trust(
        namespace, trusted_namespace)
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(out, indent=4, sort_keys=True))


def _show_events(ctx, fetch):
    try:
        events = fetch()
    except IncapableException as e:
        print(str(e))
        sys.exit(1)

    if ctx.obj['OUTPUT'] == 'pretty':
        x = PrettyTable()
        x.field_names = ['timestamp', 'node', 'duration', 'message', 'extra']
        for e in events:
            e['timestamp'] = datetime.datetime.fromtimestamp(e['timestamp'])
            x.add_row([e['timestamp'], _field(e['fqdn']),
                       _field(e['duration']), _field(e['message']),
                       _field(e.get('extra', ''))])
        print(x)

    elif ctx.obj['OUTPUT'] == 'simple':
        print('timestamp,node,duration,message,extra')
        for e in events:
            e['timestamp'] = datetime.datetime.fromtimestamp(e['timestamp'])
            print('%s,%s,%s,%s,%s'
                  % (e['timestamp'], _field(e['fqdn']),
                     _field(e['duration']), _field(e['message']),
                     _field(e.get('extra', ''))))

    elif ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(events, indent=4, sort_keys=True))


@namespace.command(name='events',
                   help=('Display events for a namespace. A claim\'s deletion is recorded here, '
                         'because a claim\'s own events are removed with it.\n\n'
                         'NAMESPACE: The name of the namespace'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.option('-t', '--type', help='The event type to return')
@click.option('-l', '--limit', type=click.IntRange(min=1),
              help='The maximum number of events to return')
@click.pass_context
def namespace_events(ctx, namespace=None, type=None, limit=None):
    _show_events(ctx, lambda: ctx.obj['CLIENT'].get_namespace_events(
        namespace, event_type=type, limit=limit))


@click.group(help='Namespace capacity claim commands')
def claim():
    pass


def _get_claims(ctx, param, incomplete):
    # The second argument is the click Parameter, not the arguments seen so
    # far -- _get_namespaces names it `args`, but click calls every
    # shell_complete callback as (ctx, param, incomplete). The namespace a
    # claim hangs off comes from the partially parsed context instead, and
    # is absent while the user is still typing it, in which case there is
    # nothing to list yet.
    namespace = ctx.params.get('namespace')
    if not namespace:
        return []

    choices = [c['uuid'] for c in
               util.get_client(ctx).get_namespace_claims(namespace)]
    return [arg for arg in choices if arg.startswith(incomplete)]


def _claim_expiry(c):
    """Render a claim's expiry, which is a unix timestamp on the wire.

    The key is indexed directly, like every other claim field, so a server
    which stopped sending it fails the same way as any other missing field
    rather than silently rendering a claim as though it never expires. A
    null value is a different thing and does render empty.
    """
    if not c['expires_at']:
        return ''
    return str(datetime.datetime.fromtimestamp(c['expires_at']))


def _claim_rows(claims):
    for c in claims:
        yield [c['uuid'], c['state'], c['coverage_state'],
               '%s / %s' % (c['used_cpus'], c['limit_cpus']),
               '%s / %s' % (c['used_memory_mb'], c['limit_memory_mb']),
               '%s / %s' % (c['used_disk_gb'], c['limit_disk_gb']),
               _claim_expiry(c)]


# A claim's two states are two different facts and are never merged into a
# single status column: state is the object's existence (created / deleted),
# where every other object publishes it, and coverage_state is whether the
# claim currently covers placements (active / expired). An expired claim
# reads as state created, coverage_state expired, and it still has a row an
# operator has to delete by hand.
CLAIM_COLUMNS = ['uuid', 'state', 'coverage', 'cpus', 'memory mb', 'disk gb',
                 'expires']


@claim.command(name='list',
               help=('List the capacity claims held by a namespace, or with --all by every '
                     'namespace.\n\n'
                     'NAMESPACE: The name of the namespace. Give exactly one of NAMESPACE and --all.\n\n'
                     'Every claim is listed whatever its coverage state, because an expired claim '
                     'still has to be deleted by hand. --coverage narrows the --all listing to active '
                     'or expired claims; a namespace\'s own listing cannot be filtered, so it needs '
                     '--all. The --all listing leads with a namespace column.'))
@click.argument('namespace', type=click.STRING, required=False, shell_complete=_get_namespaces)
@click.option('--all', 'all_namespaces', is_flag=True, default=False,
              help='List the claims of every namespace in the cluster')
@click.option('--coverage', type=click.Choice(['active', 'expired']), default=None,
              help='With --all, only list claims in this coverage state')
@click.pass_context
def claim_list(ctx, namespace=None, all_namespaces=False, coverage=None):
    if (namespace is not None) == all_namespaces:
        raise click.UsageError('Give exactly one of NAMESPACE and --all.', ctx=ctx)
    # The cluster listing filters on coverage on the server. A namespace's
    # own listing has no filter, and deliberately lists every claim, so
    # --coverage there is refused rather than filtered here.
    if coverage is not None and not all_namespaces:
        raise click.UsageError('--coverage needs --all: a namespace\'s own claim listing cannot be '
                               'filtered by coverage.', ctx=ctx)

    columns = CLAIM_COLUMNS
    if all_namespaces:
        try:
            claims = ctx.obj['CLIENT'].get_cluster_claims(coverage_state=coverage)
        except IncapableException as e:
            print(str(e))
            sys.exit(1)
        # The namespace leads, and state and coverage stay two columns, for
        # the reason given above CLAIM_COLUMNS.
        columns = ['namespace'] + CLAIM_COLUMNS
        rows = [[c['namespace']] + row for c, row in zip(claims, _claim_rows(claims))]
    else:
        claims = ctx.obj['CLIENT'].get_namespace_claims(namespace)
        rows = list(_claim_rows(claims))

    if ctx.obj['OUTPUT'] == 'pretty':
        x = PrettyTable()
        x.field_names = columns
        for row in rows:
            x.add_row([_field(f) for f in row])
        print(x)

    elif ctx.obj['OUTPUT'] == 'simple':
        print(','.join(columns))
        for row in rows:
            print(','.join(_field(f) for f in row))

    elif ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(claims, indent=4, sort_keys=True))


@claim.command(name='show',
               help=('Show a capacity claim.\n\n'
                     'NAMESPACE:  The name of the namespace\n'
                     'CLAIM_UUID: The UUID of the claim'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('claim_uuid', type=click.STRING, shell_complete=_get_claims)
@click.pass_context
def claim_show(ctx, namespace=None, claim_uuid=None):
    c = ctx.obj['CLIENT'].get_namespace_claim(namespace, claim_uuid)

    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(c, indent=4, sort_keys=True))
        return

    format_string = '%-19s: %s'
    if ctx.obj['OUTPUT'] == 'simple':
        format_string = '%s:%s'

    # The peak_used_* keys arrived in shakenfist 1b54cca3c9 with no
    # capability token, unlike the fields around them, so an older server
    # omits them. They are not indexed directly for that reason, which
    # departs from the direct indexing _claim_expiry relies on.
    for key in ['uuid', 'namespace', 'state', 'coverage_state',
                'limit_cpus', 'used_cpus', 'limit_memory_mb',
                'used_memory_mb', 'limit_disk_gb', 'used_disk_gb']:
        print(format_string % (key, _field(c[key])))
        if key.startswith('used_'):
            peak_key = 'peak_' + key
            print(format_string
                  % (peak_key, _field(util.render_optional(c, peak_key))))
    print(format_string % ('expires_at', _claim_expiry(c)))


@claim.command(name='create',
               help="""
Claim aggregate cluster capacity for a namespace.

A claim declares how much capacity a namespace expects to hold at once.
The cluster accounts placements in the namespace against it, and will not
promise capacity it does not have -- so creating a claim can be refused
when the cluster is full. A placement which would take the namespace past
its claim is refused rather than merely recorded, and the refusal names
the dimension the claim ran out of.

\b
NAMESPACE: The name of the namespace
""")
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.option('--cpus', type=click.INT, required=True,
              help='The number of vCPUs this namespace may hold at once')
@click.option('--memory-mb', type=click.INT, required=True,
              help='Instance memory in megabytes')
@click.option('--disk-gb', type=click.INT, required=True,
              help='Instance disk in gigabytes')
@click.option('--expires-in', type=click.INT, required=True,
              help=('How long the claim lasts, in seconds. This is a '
                    'duration and not a time, because the expiry is '
                    'computed from the cluster\'s clock'))
@click.pass_context
def claim_create(ctx, namespace=None, cpus=None, memory_mb=None,
                 disk_gb=None, expires_in=None):
    c = ctx.obj['CLIENT'].create_namespace_claim(
        namespace, cpus, memory_mb, disk_gb, expires_in)
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(c, indent=4, sort_keys=True))
    else:
        print(_field(c['uuid']))


@claim.command(name='update',
               help="""
Grow, shrink or re-date a capacity claim.

Only the dimensions you name are changed, so re-dating a claim does not
disturb its limits. A claim cannot be shrunk below what it is already
using, and growing one can be refused if the cluster does not have the
capacity to promise.

\b
NAMESPACE:  The name of the namespace
CLAIM_UUID: The UUID of the claim
""")
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('claim_uuid', type=click.STRING, shell_complete=_get_claims)
@click.option('--cpus', type=click.INT, default=None,
              help='The new vCPU limit')
@click.option('--memory-mb', type=click.INT, default=None,
              help='The new memory limit, in megabytes')
@click.option('--disk-gb', type=click.INT, default=None,
              help='The new disk limit, in gigabytes')
@click.option('--expires-in', type=click.INT, default=None,
              help='A new lifetime, in seconds from now')
@click.pass_context
def claim_update(ctx, namespace=None, claim_uuid=None, cpus=None,
                 memory_mb=None, disk_gb=None, expires_in=None):
    if (cpus is None and memory_mb is None and disk_gb is None
            and expires_in is None):
        # The server rejects an empty body, but here we already know the
        # user named nothing, and a local error names the options they
        # could have used. The library layer deliberately does not do this
        # -- it cannot tell "the caller meant nothing" from "the caller
        # computed nothing" -- but a command line can.
        print('No changes requested. Name at least one of --cpus, '
              '--memory-mb, --disk-gb or --expires-in.')
        sys.exit(1)

    # Deliberately passes through the options which were not supplied as
    # None, so the client sends a body naming only what changed. Filling
    # them in from a previous read would turn a re-date into a resize.
    c = ctx.obj['CLIENT'].update_namespace_claim(
        namespace, claim_uuid, limit_cpus=cpus, limit_memory_mb=memory_mb,
        limit_disk_gb=disk_gb, expires_in_seconds=expires_in)
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(c, indent=4, sort_keys=True))


@claim.command(name='delete',
               help=('Delete a capacity claim, returning its capacity to '
                     'the cluster.\n\n'
                     'NAMESPACE:  The name of the namespace\n'
                     'CLAIM_UUID: The UUID of the claim'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('claim_uuid', type=click.STRING, shell_complete=_get_claims)
@click.pass_context
def claim_delete(ctx, namespace=None, claim_uuid=None):
    c = ctx.obj['CLIENT'].delete_namespace_claim(namespace, claim_uuid)
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(c, indent=4, sort_keys=True))


@claim.command(name='events',
               help=('Display events for a capacity claim.\n\n'
                     'NAMESPACE: The name of the namespace\n\n'
                     'CLAIM_UUID: The UUID of the claim'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('claim_uuid', type=click.STRING, shell_complete=_get_claims)
@click.option('-t', '--type', help='The event type to return')
@click.option('-l', '--limit', type=click.IntRange(min=1),
              help='The maximum number of events to return')
@click.pass_context
def claim_events(ctx, namespace=None, claim_uuid=None, type=None, limit=None):
    _show_events(ctx, lambda: ctx.obj['CLIENT'].get_namespace_claim_events(
        namespace, claim_uuid, event_type=type, limit=limit))


# Holds are a sub-group of their own rather than three more commands on
# the claim group, because a hold listing and a claim listing are both
# spelled "list" and only one of them can own that name.
#
# Booking, listing and releasing holds are all cluster administration
# operations, even though a hold hangs off a namespace's claim: room
# booked for one namespace on a particular node is room refused to every
# other one. The server answers a caller who is not a cluster
# administrator with a 401.
@click.group(help='Capacity claim shape hold commands')
def hold():
    pass


# A hold's node and its instance are each meaningful when empty, so they
# are columns of their own and are never folded into one status. An empty
# node means the hold was displaced and now defends nothing, with
# displaced_from naming the node which owed the room -- which is what
# whoever decides where to ask for it again has to know, because the
# server never re-books a displaced hold. An empty instance means nothing
# has consumed the booking yet.
HOLD_COLUMNS = ['uuid', 'cpus', 'memory mb', 'disk gb', 'node',
                'displaced from', 'instance']


def _hold_rows(holds):
    for h in holds:
        yield [h['uuid'], h['cpus'], h['memory_mb'], h['disk_gb'],
               h['node_uuid'], h['displaced_from'], h['instance_uuid']]


def _show_holds(ctx, holds):
    """Render holds, which every hold command returns one or more of.

    The fields are indexed directly, as a claim's are: these verbs are
    gated on the capability which introduced the whole sub-resource, so a
    server which answers them at all sends every field, and a server which
    stopped sending one should fail here rather than render a hold as
    though it were booked on no node.
    """
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(holds, indent=4, sort_keys=True))

    elif ctx.obj['OUTPUT'] == 'pretty':
        x = PrettyTable()
        x.field_names = HOLD_COLUMNS
        for row in _hold_rows(holds):
            x.add_row([_field(f) for f in row])
        print(x)

    elif ctx.obj['OUTPUT'] == 'simple':
        print(','.join(HOLD_COLUMNS))
        for row in _hold_rows(holds):
            print(','.join(_field(f) for f in row))


@hold.command(name='list',
              help=('List the shape holds booked against a capacity claim, '
                    'oldest first.\n\n'
                    'A claim which has booked nothing lists nothing, which '
                    'is a different answer from a claim which does not '
                    'exist.\n\n'
                    'NAMESPACE:  The name of the namespace\n'
                    'CLAIM_UUID: The UUID of the claim'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('claim_uuid', type=click.STRING, shell_complete=_get_claims)
@click.pass_context
def hold_list(ctx, namespace=None, claim_uuid=None):
    try:
        holds = ctx.obj['CLIENT'].get_namespace_claim_holds(
            namespace, claim_uuid)
    except IncapableException as e:
        print(str(e))
        sys.exit(1)

    _show_holds(ctx, holds)


@hold.command(name='book',
              help="""
Book room inside a capacity claim for a set of shapes, one hold each.

Each shape is placed on the node the scheduler would have chosen for it
had it been a create, and the room is booked there, so that a later create
of that shape has somewhere to go which no other placement can take
first. Booking is all or nothing: a set the claim or the cluster cannot
take books nothing at all.

A shape takes no affinity document. A hold is booked on a node rather than
against a rule, and the affinity a create is filtered against is its own,
evaluated when it consumes the hold.

\b
NAMESPACE:  The name of the namespace
CLAIM_UUID: The UUID of the claim
""")
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('claim_uuid', type=click.STRING, shell_complete=_get_claims)
@click.option('--shape', 'shape', type=click.STRING, multiple=True,
              help=util.SHAPE_HELP)
@click.pass_context
def hold_book(ctx, namespace=None, claim_uuid=None, shape=None):
    if not shape:
        raise click.UsageError('Name at least one --shape to book.', ctx=ctx)

    shapes = [util.parse_shape(s) for s in shape]
    try:
        holds = ctx.obj['CLIENT'].book_namespace_claim_holds(
            namespace, claim_uuid, shapes)
    except IncapableException as e:
        print(str(e))
        sys.exit(1)

    _show_holds(ctx, holds)


@hold.command(name='release',
              help=('Release one shape hold, returning its room to the node '
                    'and the claim.\n\n'
                    'The hold is shown as it was immediately before it was '
                    'released, so the room given back can be accounted for '
                    'without reading the booking first.\n\n'
                    'NAMESPACE:  The name of the namespace\n'
                    'CLAIM_UUID: The UUID of the claim\n'
                    'HOLD_UUID:  The UUID of the hold'))
@click.argument('namespace', type=click.STRING, shell_complete=_get_namespaces)
@click.argument('claim_uuid', type=click.STRING, shell_complete=_get_claims)
@click.argument('hold_uuid', type=click.STRING)
@click.pass_context
def hold_release(ctx, namespace=None, claim_uuid=None, hold_uuid=None):
    try:
        h = ctx.obj['CLIENT'].release_namespace_claim_hold(
            namespace, claim_uuid, hold_uuid)
    except IncapableException as e:
        print(str(e))
        sys.exit(1)

    # The released hold is rendered through the listing's renderer rather
    # than printed only in JSON, because the room it gave back is the thing
    # the caller came for and a silent release tells them nothing.
    _show_holds(ctx, [h])


claim.add_command(hold)
namespace.add_command(claim)
