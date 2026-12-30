import base64
import datetime
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile

import click
from prettytable import PrettyTable

from shakenfist_client import apiclient
from shakenfist_client import util


@click.group(help='Instance commands')
def instance():
    pass


# --networkspec is declared on both instance create and instance
# add-interface, and both read it with _parse_detailed_netspec(), so the
# help text is written once. The boolean spellings come from
# util.API_BOOLEAN_HELP rather than being spelled out again here: the set
# is the server's, and a second wording of it is a second thing to
# correct when the server's set changes, which is exactly the drift the
# shared reader exists to prevent.
_NETWORKSPEC_HELP = (
    'A long form "networkspec" definition of a network to attach, using '
    'comma-separated key=value elements. The float= value takes any '
    'boolean spelling the API accepts (%s), and anything else is '
    'refused.' % util.API_BOOLEAN_HELP)


def _get_instances(ctx, args, incomplete):
    instances = util.get_client(ctx).get_instances()
    choices = [i[key] for key in ['uuid', 'name'] for i in instances]
    return [arg for arg in choices if arg.startswith(incomplete)]


def _warn_if_timing_unsupported(ctx, timings):
    """Warn when the user asked for a budget this server cannot accept.

    The client is deliberately silent when it has nothing to send,
    because an omitted flag means "whatever the server does by default"
    and that is exactly what an old server gives. A value the user typed
    is a different thing: dropping it silently hands them an operation
    with the server's default budget rather than the one they asked for,
    and no clue why.

    ``timings`` is a plain dict keyed by the flag name as the user typed
    it, so the warning can name the flag rather than the kwarg.
    """
    asked = sorted(name for name, value in timings.items() if value is not None)
    if not asked:
        return
    if ctx.obj['CLIENT'].check_capability('agentoperation-deadlines'):
        return

    print('Warning: the API server version you are talking to does not support '
          '%s; the server default applies instead.' % ', '.join(asked),
          file=sys.stderr)


def _get_interfaces(ctx, instance):
    if instance.get('interfaces'):
        return instance['interfaces']
    try:
        return util.get_client(ctx).get_instance_interfaces(instance['uuid'])
    except apiclient.ResourceNotFoundException:
        return []


def _convert_metadata(key, value, param_hint):
    """Read a metadata value, parsing JSON for the keys which carry it.

    Raises click.BadParameter rather than printing, because printing and
    re-raising left both callers catching the exception and returning
    without an exit code, which told a script the command had succeeded
    (issue #505).
    """
    RESERVED_TAGS = ['tags', 'affinity']
    if key in RESERVED_TAGS:
        try:
            value = json.loads(value)
        except json.decoder.JSONDecodeError as e:
            raise click.BadParameter(
                'reserved metadata keys (%s) must contain valid JSON: %s'
                % (', '.join(RESERVED_TAGS), e), param_hint=param_hint)
    return value


@instance.command(name='list', help='List instances')
@click.option('-a', '--all', is_flag=True,
              help='Include instances in error and deleted instances')
@click.pass_context
def instance_list(ctx, all=False):
    insts = ctx.obj['CLIENT'].get_instances(all=all)

    if ctx.obj['OUTPUT'] == 'pretty':
        x = PrettyTable()
        x.field_names = ['uuid', 'name', 'namespace',
                         'cpus', 'memory', 'hypervisor',
                         'power state', 'state', 'interfaces']
        x.align['interfaces'] = 'l'

        for i in insts:
            ifaces = []
            for interface in _get_interfaces(ctx, i):
                iface = (f"{interface['order']}: "
                         f"{interface.get('ipv4', 'No address assigned')}")
                if interface.get('floating'):
                    iface += ' ({})'.format(interface['floating'])
                ifaces.append(iface)

            x.add_row([i['uuid'], i['name'], i['namespace'],
                       i['cpus'], i['memory'], i['node'],
                       i.get('power_state', 'unknown'), i['state'],
                       '\n'.join(ifaces)])
        print(x)

    elif ctx.obj['OUTPUT'] == 'simple':
        print('uuid,name,namespace,cpus,memory,hypervisor,power state,state,'
              'interfaces')
        for i in insts:
            ifaces = []
            for interface in _get_interfaces(ctx, i):
                iface = f"{interface['order']}:{interface.get('ipv4', 'None')}"
                if interface.get('floating'):
                    iface += '({})'.format(interface['floating'])
                ifaces.append(iface)

            print('%s,%s,%s,%s,%s,%s,%s,%s,%s'
                  % (i['uuid'], i['name'], i['namespace'],
                     i['cpus'], i['memory'], i['node'],
                     i.get('power_state', 'unknown'), i['state'],
                     ';'.join(ifaces)))

    elif ctx.obj['OUTPUT'] == 'json':
        export_insts = []
        for i in insts:
            i['interfaces'] = _get_interfaces(ctx, i)
            export_insts.append(i)
        print(json.dumps({'instances': export_insts},
                         indent=4, sort_keys=True))


def _pretty_data(row, space_rules):
    ret = ''
    for key in space_rules:
        ret += key + '=' + str(row.get(key, '')).ljust(space_rules[key]) + '  '
    return ret


def _pretty_dict(lead_space, rows, space_rules):
    ret = ''

    if rows:
        ret += _pretty_data(rows[0], space_rules)
    for r in rows[1:]:
        ret += '\n'.ljust(lead_space + 1) + _pretty_data(r, space_rules)

    return ret


def _show_instance(ctx, i, include_snapshots=False, include_agentoperations=False):
    if not i:
        print('Instance not found')
        sys.exit(1)

    metadata = ctx.obj['CLIENT'].get_instance_metadata(i['uuid'])
    interfaces = ctx.obj['CLIENT'].get_instance_interfaces(i['uuid'])
    if include_snapshots:
        snapshots = ctx.obj['CLIENT'].get_instance_snapshots(i['uuid'])
    if include_agentoperations:
        agentops = ctx.obj['CLIENT'].get_instance_agentoperations(i['uuid'], all=True)

    if ctx.obj['OUTPUT'] == 'json':
        out = util.filter_dict(i, ['uuid', 'name', 'namespace', 'cpus', 'memory',
                                   'disk_spec', 'video', 'node', 'console_port',
                                   'vdi_port', 'vdi_tls_port', 'ssh_key', 'user_data',
                                   'power_state', 'state', 'uefi', 'secure_boot',
                                   'nvram_template', 'side_channels', 'agent_state'])
        out['network_interfaces'] = []
        for interface in interfaces:
            util.show_interface(ctx, interface, out)

        out['metadata'] = metadata

        if include_snapshots:
            out['snapshots'] = []
            for snap in snapshots:
                out['snapshots'].append(util.filter_dict(
                    snap, ['uuid', 'device', 'created']))

        if include_agentoperations:
            out['agent_operations'] = agentops

        print(json.dumps(out, indent=4, sort_keys=True))
        return

    if ctx.obj['OUTPUT'] == 'simple':
        format_string = '%s:%s'
    else:
        format_string = '%-14s: %s'
        d_space = {'type': 5, 'bus': 4, 'size': 3, 'base': 0}
        v_space = {'model': 0, 'memory': 0, 'vdi': 0}

    print(format_string % ('uuid', i['uuid']))
    print(format_string % ('name', i['name']))
    print(format_string % ('namespace', i['namespace']))
    print(format_string % ('cpus', i['cpus']))
    print(format_string % ('memory', i['memory']))
    print(format_string % ('uefi', i.get('uefi', False)))
    print(format_string % ('secure boot', i.get('secure_boot', False)))
    print(format_string % ('nvram template', i.get('nvram_template')))

    if ctx.obj['OUTPUT'] == 'pretty':
        print(format_string % ('disk spec', _pretty_dict(16, i['disk_spec'], d_space)))
    if ctx.obj['OUTPUT'] == 'pretty':
        print(format_string % ('video', _pretty_dict(16, (i['video'],), v_space)))
    print(format_string % ('node', i.get('node', '')))
    print(format_string % ('power state', i.get('power_state', '')))
    print(format_string % ('state', i.get('state', '')))
    print(format_string % ('agent state', i.get('agent_state', '')))
    print(format_string % ('error message', i.get('error_message', '')))

    # NOTE(mikal): I am not sure we should expose this, but it will do
    # for now until a proxy is written.
    print(format_string % ('console port', i.get('console_port', '')))

    print(format_string % ('vdi port', i.get('vdi_port', '')))
    if i.get('vdi_tls_port'):
        print(format_string % ('vdi tls port', i.get('vdi_tls_port', '')))

    print(format_string % ('side channels', ' '.join(i.get('side_channels', []))))

    print()
    print(format_string % ('ssh key', i['ssh_key']))
    print(format_string % ('user data', i['user_data']))

    if ctx.obj['OUTPUT'] == 'simple':
        print()
        print('disk_spec,type,bus,size,base')
        for d in i['disk_spec']:
            print('disk_spec,{},{},{},{}'.format(
                d['type'], d['bus'], d['size'], d['base']))

    if ctx.obj['OUTPUT'] == 'simple':
        print()
        print('video,model,memory')
        print('video,{},{}'.format(i['video']['model'], i['video']['memory']))

    print()
    if ctx.obj['OUTPUT'] == 'pretty':
        format_string = '    %-8s: %s'
        print('Metadata:')
        for key in metadata:
            print(format_string % (key, metadata[key]))

    else:
        print('metadata,key,value')
        for key in metadata:
            print(f'metadata,{key},{metadata[key]}')

    print()
    if ctx.obj['OUTPUT'] == 'pretty':
        print('Interfaces:')
        for interface in interfaces:
            print()
            util.show_interface(ctx, interface)

    else:
        print('iface,interface uuid,network uuid,macaddr,order,ipv4,floating,model')
        for interface in interfaces:
            util.show_interface(ctx, interface)

    if include_snapshots:
        print()
        if ctx.obj['OUTPUT'] == 'pretty':
            format_string = '    %-8s: %s'
            print('Snapshots:')
            for snap in snapshots:
                print()
                print(format_string % ('uuid', snap['uuid']))
                print(format_string % ('device', snap['device']))
                print(format_string % (
                    'created', datetime.datetime.fromtimestamp(snap['created'])))
        else:
            print('snapshot,uuid,device,created')
            for snap in snapshots:
                print('snapshot,%s,%s,%s'
                      % (snap['uuid'], snap['device'],
                         datetime.datetime.fromtimestamp(snap['created'])))

    if include_agentoperations:
        print()
        if ctx.obj['OUTPUT'] == 'pretty':
            print('Agent Operations:')
            print()

            x = PrettyTable()
            x.field_names = ['uuid', 'state', 'commands']
            for agentop in agentops:
                cmds = []
                for cmd in agentop.get('commands', []):
                    cmds.append(cmd['command'])
                x.add_row([agentop['uuid'], agentop['state'], '; '.join(cmds)])
            print(x)

        else:
            print('agentop,uuid,state,commands')
            for agentop in agentops:
                cmds = []
                for cmd in agentop.get('commands', []):
                    cmds.append(cmd['command'])
                print('agentop, %s,%s,%s'
                      % (agentop['uuid'], agentop['state'], ';'.join(cmds)))


@instance.command(name='show', help='Show an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('-s', '--snapshots', type=click.BOOL, is_flag=True, default=False)
@click.option('-a', '--agentoperations', type=click.BOOL, is_flag=True, default=False)
@click.pass_context
def instance_show(ctx, instance_ref=None, snapshots=False, agentoperations=False):
    _show_instance(ctx, ctx.obj['CLIENT'].get_instance(
        instance_ref), include_snapshots=snapshots, include_agentoperations=agentoperations)


def _parse_spec(spec):
    if '@' not in spec:
        return spec, None
    return spec.split('@')


# The long form network, disk and video specs are all "comma separated
# key=value", and each used to carry its own copy of the reading. The
# copies drifted: the network one refused a malformed element with
# click.BadParameter and exit 2 while the other two printed and returned,
# which exits 0 and tells a script the create succeeded (issue #505). One
# reader is what keeps them refusing alike.
def _parse_keyvalue_elements(spec, param_hint, noun):
    """Read a comma separated key=value spec, refusing anything else.

    Raises click.BadParameter, which click renders as a usage error and
    exits 2 on, naming param_hint so a caller who passed several of these
    options knows which value was refused.
    """
    defn = {}
    for elem in spec.split(','):
        s = elem.split('=')
        if len(s) != 2:
            # An empty element is what a trailing comma leaves behind, and
            # quoting it gives a message ending in a colon and nothing
            # else, so it is named rather than quoted.
            if not elem:
                raise click.BadParameter(
                    '%s specification has an empty element, and each '
                    'should be key=value' % noun, param_hint=param_hint)
            raise click.BadParameter(
                '%s specification element should be key=value: %s'
                % (noun, elem), param_hint=param_hint)
        defn[s[0]] = s[1]

    return defn


def _parse_detailed_netspec(spec):
    defn = _parse_keyvalue_elements(spec, '--networkspec', 'network')

    if 'float' in defn:
        # Read the way the API reads it, not with a list of the two
        # spellings this client happened to think of. float=yes,
        # float=1, float=on and float=TRUE all mean true to the
        # server, to the published schema and to the ansible
        # collection, and each of them silently meant false here, so
        # the instance came up without a floating IP and nothing said
        # why (issue #401).
        value = util.spec_boolean(defn['float'])
        if value is None:
            # Refused rather than guessed at. The server reads an
            # unknown spelling as bool(), which makes every non-empty
            # string true, so sending it on would turn a typo into a
            # floating IP nobody asked for.
            raise click.BadParameter(
                'float=%s is not a boolean: use %s'
                % (defn['float'], util.API_BOOLEAN_HELP),
                param_hint='--networkspec')
        defn['float'] = value

    return defn


# TODO(mikal): this misses the detailed version of disk and network specs, as well
# as guidance on how to use the video command line. We need to rethink how we're
# doing this, as its getting pretty long.
@instance.command(name='create',
                  help=("""
Create an instance.

\b
NAME:   The name of the instance.
CPUS:   The number of vCPUs for the instance.
MEMORY: The amount of RAM for the instance in MB.

You may specify more than one disk or network for an instance, with the
order you specify them being significant.
"""))
@click.argument('name', type=click.STRING)
@click.argument('cpus', type=click.INT)
@click.argument('memory', type=click.INT)
@click.option('-n', '--network', type=click.STRING, multiple=True,
              shell_complete=util.get_networks,
              help='A short form definition of a network to attach.')
@click.option('-f', '--floated', type=click.STRING, multiple=True,
              shell_complete=util.get_networks,
              help='As for --network, but with implied float of the interface.')
@click.option('-N', '--networkspec', type=click.STRING, multiple=True,
              help=_NETWORKSPEC_HELP)
@click.option('-d', '--disk', type=click.STRING, multiple=True,
              help='A short from definition of a disk to attach.')
@click.option('-D', '--diskspec', type=click.STRING, multiple=True,
              help='A long form "diskspec" definition of a disk to attach.')
@click.option('-i', '--sshkey', type=click.Path(exists=True),
              help='The path to a ssh public key to configure via config drive.')
@click.option('-I', '--sshkeydata', type=click.STRING,
              help='A ssh public key as a string to configure via config drive.')
@click.option('-u', '--userdata', type=click.Path(exists=True),
              help=('The path to a file containing user data provided '
                    'to the instance via config drive.'))
@click.option('-U', '--encodeduserdata', type=click.STRING,
              help=('Base64 encoded user data to provide to the instance via '
                    'config drive.'))
@click.option('-p', '--placement', type=click.STRING,
              help='Force placement of instance on specified node.')
# A different thing from --placement, and the help says so in as many
# words: --placement names a node and overrides the scheduler, while
# --hold names a booking the cluster already made and the scheduler
# already chose a node for. Naming neither is the ordinary case, and does
# not mean no hold is used -- a create consumes whichever of the
# namespace's holds fits it best, if any.
@click.option('--hold', type=click.STRING,
              help=('Consume a capacity hold this namespace has already '
                    'booked, by UUID. The instance is placed on the node '
                    'that hold is booked on, taking the room booked there '
                    'rather than competing for room with every other '
                    'placement. This is not --placement: --placement names '
                    'a node to force, while a hold is a booking the '
                    'cluster made and placed.'))
@click.option('-V', '--videospec', type=click.STRING,
              help='A detailed "videospec" definition of the video configuration.')
@click.option('--configdrive', type=click.Choice(['openstack-disk', 'none'],
                                                 case_sensitive=False),
              default='openstack-disk', help='Select config drive format.')
@click.option('--namespace', type=click.STRING,
              help=('If you are an admin, you can create this object in a '
                    'different namespace.'))
@click.option('--bios/--uefi', is_flag=True, default=True,
              help='Pass --uefi to use UEFI boot instead of BIOS boot.')
@click.option('--no-secure-boot/--secure-boot', is_flag=True, default=True,
              help=('Pass --secure-boot to enable UEFI secure boot. This implies '
                    'UEFI boot.'))
@click.option('--nvram-template', type=click.STRING,
              help=('A label or blob UUID to use as a template for UEFI NVRAM. '
                    'This is sometimes required for secure boot.'))
@click.option('--force', is_flag=True, default=False,
              help='Allow very small memory instances.')
@click.option('-m', '--metadata', type=click.STRING, multiple=True,
              help='Add key=value pair to instance metadata eg. affinity=\'{"require_without_tag": ["batch"]}\'')
@click.option('-s', '--side-channel', type=click.STRING, multiple=True,
              help=('A named side channel which will appear inside the guest as a '
                    'virtio-serial port or vsock device. If not specified, the '
                    'server applies its default set (currently sf-agent and '
                    'sf-agent2, which the in-guest agent requires).'))
@click.option('--no-side-channels', is_flag=True, default=False,
              help=('Create the instance with no side channels at all. This '
                    'disables the in-guest agent.'))
@click.pass_context
def instance_create(ctx, name=None, cpus=None, memory=None, network=None, floated=None,
                    networkspec=None, disk=None, diskspec=None, sshkey=None, sshkeydata=None,
                    userdata=None, encodeduserdata=None, placement=None, hold=None,
                    videospec=None, namespace=None, bios=True, force=False, configdrive=None,
                    no_secure_boot=True, nvram_template=None, metadata=None, side_channel=None,
                    no_side_channels=False):
    if memory < 128 and not force:
        raise click.BadParameter(
            '%dMB is very small; pass --force if that is deliberate' % memory,
            param_hint='MEMORY')

    if len(disk) < 1 and len(diskspec) < 1:
        raise click.UsageError(
            'You must specify at least one disk, with --disk or --diskspec.')

    # Because of the way click works, the logic for the BIOS vs UEFI boot flag and
    # the secure boot flag are a bit weird. Fix it up to what the API expects...
    uefi = not bios
    secure_boot = not no_secure_boot

    sshkey_content = None
    if sshkey:
        with open(sshkey) as f:
            sshkey_content = f.read()
    if sshkeydata:
        sshkey_content = sshkeydata

    userdata_content = None
    if userdata:
        with open(userdata) as f:
            userdata_content = f.read()
        userdata_content = str(base64.b64encode(
            userdata_content.encode('utf-8')), 'utf-8')
    if encodeduserdata:
        userdata_content = encodeduserdata

    diskdefs = []
    for d in disk:
        p = _parse_spec(d)
        size, base = p
        try:
            size_int = int(size)
        except ValueError:
            raise click.BadParameter(
                'disk size is not an integer: %s' % size, param_hint='--disk')

        diskdefs.append({
            'size': size_int,
            'base': base,
            'bus': None,
            'type': 'disk',
        })
    for d in diskspec:
        diskdefs.append(_parse_keyvalue_elements(d, '--diskspec', 'disk'))

    netdefs = []
    for n in floated:
        network_uuid, address = _parse_spec(n)
        netdefs.append({
            'network_uuid': network_uuid,
            'macaddress': None,
            'model': 'virtio',
            'float': True
        })
        if address:
            netdefs[-1]['address'] = address
    for n in network:
        network_uuid, address = _parse_spec(n)
        netdefs.append({
            'network_uuid': network_uuid,
            'macaddress': None,
            'model': 'virtio'
        })
        if address:
            netdefs[-1]['address'] = address
    for n in networkspec:
        netdefs.append(_parse_detailed_netspec(n))

    video = {'model': 'cirrus', 'memory': 16384}
    if videospec:
        video.update(_parse_keyvalue_elements(videospec, '--videospec', 'video'))

    metadata_def = {}
    for m in metadata:
        try:
            key, val = m.split('=')
        except ValueError:
            raise click.BadParameter(
                'metadata should be key=value: %s' % m, param_hint='--metadata')
        metadata_def[key] = _convert_metadata(key, val, '--metadata')

    # click's multiple=True options default to an empty tuple, but the API
    # distinguishes between None ("apply the server's default side channels,
    # currently sf-agent and sf-agent2") and an empty list ("no side channels
    # at all, disabling the in-guest agent"). Sending the empty tuple through
    # as-is silently disabled the agent on every instance created without an
    # explicit --side-channel flag, so map "unspecified" to None and require
    # --no-side-channels for the explicit empty case.
    if no_side_channels:
        if side_channel:
            raise click.UsageError(
                'You cannot specify both --side-channel and --no-side-channels')
        side_channels = []
    elif side_channel:
        side_channels = list(side_channel)
    else:
        side_channels = None

    kwargs = {
        'force_placement': placement,
        'hold': hold,
        'namespace': namespace,
        'video': video,
        'uefi': uefi,
        'configdrive': configdrive,
        'secure_boot': secure_boot,
        'nvram_template': nvram_template,
        'metadata': metadata_def,
        'side_channels': side_channels
    }

    try:
        i = ctx.obj['CLIENT'].create_instance(
            name, cpus, memory, netdefs, diskdefs, sshkey_content,
            userdata_content, **kwargs)
    except apiclient.IncapableException as e:
        # Only reachable when a hold was named: the client raises this
        # rather than send a hold to a cluster which has never heard of
        # them and would quietly place the instance anywhere instead. A
        # create which names no hold cannot raise it, and the show below
        # is left outside so its own calls are unaffected.
        print(str(e))
        sys.exit(1)

    _show_instance(ctx, i)


@instance.command(name='delete', help='Delete an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('--namespace', type=click.STRING)
@click.pass_context
def instance_delete(ctx, instance_ref=None, namespace=None):
    out = ctx.obj['CLIENT'].delete_instance(instance_ref, namespace=namespace)
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(out, indent=4, sort_keys=True))


@instance.command(name='delete-all', help='Delete ALL instances')
@click.option('--confirm',  is_flag=True)
@click.option('--namespace', type=click.STRING)
@click.pass_context
def instance_delete_all(ctx, confirm=False, namespace=None):
    if not confirm:
        print('You must be sure. Use option --confirm.')
        return

    ctx.obj['CLIENT'].delete_all_instances(namespace)


@instance.command(name='events', help='Display events for an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('-t', '--type', help='The event type to return')
@click.option('-l', '--limit', type=click.IntRange(min=1),
              help='The maximum number of events to return')
@click.pass_context
def instance_events(ctx, instance_ref=None, type=None, limit=None):
    events = ctx.obj['CLIENT'].get_instance_events(instance_ref, event_type=type, limit=limit)
    if ctx.obj['OUTPUT'] == 'pretty':
        x = PrettyTable()
        x.field_names = ['timestamp', 'node', 'duration', 'message', 'extra']
        for e in events:
            e['timestamp'] = datetime.datetime.fromtimestamp(e['timestamp'])
            x.add_row([e['timestamp'], e['fqdn'], e['duration'], e['message'],
                       e.get('extra', '')])
        print(x)

    elif ctx.obj['OUTPUT'] == 'simple':
        print('timestamp,node,duration,message,extra')
        for e in events:
            e['timestamp'] = datetime.datetime.fromtimestamp(e['timestamp'])
            print('%s,%s,%s,%s,%s'
                  % (e['timestamp'], e['fqdn'], e['duration'], e['message'],
                     e.get('extra', '')))

    elif ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(events, indent=4, sort_keys=True))


@instance.command(name='set-metadata', help='Set a metadata item')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.argument('key', type=click.STRING)
@click.argument('value', type=click.STRING)
@click.pass_context
def instance_set_metadata(ctx, instance_ref=None, key=None, value=None):
    value = _convert_metadata(key, value, 'VALUE')
    ctx.obj['CLIENT'].set_instance_metadata_item(instance_ref, key, value)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@instance.command(name='delete-metadata', help='Delete a metadata item')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.argument('key', type=click.STRING)
@click.pass_context
def instance_delete_metadata(ctx, instance_ref=None, key=None):
    ctx.obj['CLIENT'].delete_instance_metadata_item(instance_ref, key)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@instance.command(name='reboot', help='Reboot instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('--hard/--soft', default=False)
@click.pass_context
def instance_reboot(ctx, instance_ref=None, hard=False):
    ctx.obj['CLIENT'].reboot_instance(instance_ref, hard=hard)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@instance.command(name='poweron', help='Power on an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.pass_context
def instance_power_on(ctx, instance_ref=None):
    ctx.obj['CLIENT'].power_on_instance(instance_ref)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@instance.command(name='poweroff', help='Power off an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.pass_context
def instance_power_off(ctx, instance_ref=None):
    ctx.obj['CLIENT'].power_off_instance(instance_ref)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@instance.command(name='pause', help='Pause an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.pass_context
def instance_pause(ctx, instance_ref=None):
    ctx.obj['CLIENT'].pause_instance(instance_ref)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@instance.command(name='unpause', help='Unpause an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.pass_context
def instance_unpause(ctx, instance_ref=None):
    ctx.obj['CLIENT'].unpause_instance(instance_ref)
    if ctx.obj['OUTPUT'] == 'json':
        print('{}')


@instance.command(name='consoledata', help='Get console data for an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.argument('length', type=click.INT, default=10240)
@click.pass_context
def instance_consoledata(ctx, instance_ref=None, length=None):
    data = ctx.obj['CLIENT'].get_console_data(
        instance_ref, length=length, decode=None)
    if sys.stdout.isatty():
        data = util.sanitize_terminal_bytes(data)
    sys.stdout.buffer.write(data)
    sys.stdout.flush()


@instance.command(name='consoledelete', help='Clear the console log for this instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.pass_context
def instance_consoledelete(ctx, instance_ref=None):
    ctx.obj['CLIENT'].delete_console_data(instance_ref)


@instance.command(name='vdiconsole',
                  help='Launch a VDI console for the instance.\n\n'
                       'When the server advertises the Kerbside proxy, this '
                       'seamlessly opens a session through it; otherwise it '
                       'falls back to a direct-to-hypervisor connection. Use '
                       '--direct to force the direct path.')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('--viewer', type=click.STRING, default=None,
              help='Override viewer auto-detection: ryll, remote-viewer, or '
                   'a path.')
@click.option('--direct', is_flag=True, default=False,
              help='Force the direct-to-hypervisor path, bypassing the '
                   'Kerbside proxy.')
@click.pass_context
def instance_vdiconsole(ctx, instance_ref=None, viewer=None, direct=False):
    client = ctx.obj['CLIENT']
    use_proxy = (not direct) and client.check_capability('vdi-console-proxy')

    # Resolve the viewer executable. Auto-detection prefers ryll (shipped by
    # the [vdi] extra) and falls back to remote-viewer.
    if viewer is None:
        viewer = 'ryll' if shutil.which('ryll') else 'remote-viewer'
    viewer_exe = shutil.which(viewer) or (
        viewer if os.path.isabs(viewer) and os.access(viewer, os.X_OK)
        else None)
    if viewer_exe is None:
        sys.stderr.write(
            "Viewer '%s' not found on PATH. Install ryll "
            '(pip install shakenfist-client[vdi]) or remote-viewer, or pass '
            '--viewer.\n' % viewer)
        sys.exit(1)
    is_ryll = os.path.basename(viewer_exe) == 'ryll'

    if use_proxy and is_ryll:
        # ryll performs the token exchange itself; the JWT never touches disk.
        proxy = client.get_vdi_console_proxy(instance_ref)
        p = subprocess.run([viewer_exe, '--url', proxy['url']])
        if ctx.obj['VERBOSE']:
            print('%s process exited with %d return code'
                  % (viewer, p.returncode))
        return

    # Every other path fetches a .vv to a temp file and launches the viewer
    # against it. We don't use NamedTemporaryFile as a context manager as the
    # .vv file will also attempt to clean up the file.
    if use_proxy:
        vv = client.get_vdi_console_proxy_file(instance_ref)
    else:
        # Direct-to-hypervisor path (requires the vdi-console-helper
        # capability).
        if not client.check_capability('vdi-console-helper'):
            sys.stderr.write(
                'Unfortunately this server does not implement VDI console '
                'helpers.\n')
            sys.exit(1)
        vv = client.get_vdi_console_helper(instance_ref)

    (temp_handle, temp_name) = tempfile.mkstemp()
    os.close(temp_handle)
    try:
        with open(temp_name, 'w') as f:
            f.write(vv)

        if is_ryll:
            args = [viewer_exe, '--file', temp_name]
        else:
            args = [viewer_exe]
            # --debug is remote-viewer's flag; ryll does not accept it.
            if ctx.obj['VERBOSE']:
                args.append('--debug')
            args.append(temp_name)

        p = subprocess.run(args)
        if ctx.obj['VERBOSE']:
            print('%s process exited with %d return code'
                  % (viewer, p.returncode))
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


@instance.command(name='vdiconsolefile',
                  help='Download a .vv file for the VDI console.\n\n'
                       'When the server advertises the Kerbside proxy, this '
                       'downloads a .vv routed through the Kerbside proxy; '
                       'otherwise it falls back to a direct-to-hypervisor '
                       '.vv file. Use --direct to force the direct path. '
                       'Unlike vdiconsole, this prints the file to stdout '
                       'instead of launching a viewer.')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('--direct', is_flag=True, default=False,
              help='Force the direct-to-hypervisor path, bypassing the '
                   'Kerbside proxy.')
@click.pass_context
def instance_vdiconsolefile(ctx, instance_ref=None, direct=False):
    client = ctx.obj['CLIENT']

    if (not direct) and client.check_capability('vdi-console-proxy'):
        print(client.get_vdi_console_proxy_file(instance_ref))
        return

    if not client.check_capability('vdi-console-helper'):
        sys.stderr.write(
            'Unfortunately this server does not implement VDI console helpers.\n')
        sys.exit(1)

    print(client.get_vdi_console_helper(instance_ref))


@instance.command(name='snapshot', help='Snapshot instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('-a', '--all', is_flag=True,
              help='Snapshot all disks, not just disk 0.')
@click.option('-d', '--device', default=None,
              help='Snapshot this specific device, instead of disk 0.')
@click.option('-l', '--label_name', default=None,
              help='Label this snapshot with the specified name.')
@click.option('--delete-snapshot-after-label/--retain-snapshot-after-label',
              is_flag=True, default=False)
@click.option('--thin/--flatten', is_flag=True, default=False)
@click.pass_context
def instance_snapshot(ctx, instance_ref=None, all=False, device=None, label_name=None,
                      delete_snapshot_after_label=None, thin=None):
    snapshot = ctx.obj['CLIENT'].snapshot_instance(
        instance_ref, all, device=device, label_name=label_name,
        delete_snapshot_after_label=delete_snapshot_after_label,
        thin=thin)
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(snapshot, indent=4, sort_keys=True))
    else:
        print('Created snapshot %s' % snapshot)


@instance.command(name='upload', help=("""
Upload a file to an instance.

The uploaded file's permissions are preserved. They travel to the server
as a decimal string: an 0644 file is sent with a mode of 420, which is
the value `sf-client --json instance show -a` shows on the agent
operation's chmod command. It is decimal rather than the octal a person
would write because both readers of a numeric mode on the other side
parse it with int(), base ten, so '644' would be read as a different
mode entirely.
"""))
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.argument('source', type=click.Path(exists=True))
@click.argument('destination', type=click.Path())
@click.option('--deadline', type=click.INT, default=None,
              help='The wall clock budget in seconds for the in-guest agent operation '
              'which places the file, once the upload of the artifact to the cluster is '
              'complete. This bounds the operation on the server; it is not how long '
              'this command waits. 0 disables this budget. Omit to use the server '
              'default.')
@click.option('--progress-timeout', type=click.INT, default=None,
              help='The number of seconds of no progress on the in-guest agent operation '
              'before it is considered stalled. 0 disables this budget. Omit to use the '
              'server default.')
@click.pass_context
def instance_upload(ctx, instance_ref=None, source=None, destination=None,
                    deadline=None, progress_timeout=None):
    # Warn before anything is transferred. The capability check needs
    # nothing the upload produces, and telling someone their --deadline
    # cannot be honoured only after a multi-gigabyte file has finished
    # crossing the network is telling them far too late to act on it.
    _warn_if_timing_unsupported(
        ctx, {'--deadline': deadline, '--progress-timeout': progress_timeout})

    if not ctx.obj['CLIENT'].check_capability('blob-search-by-hash'):
        blob = None
    else:
        # We can cheat here -- if we already have a blob in the cluster with the
        # checksum of the file we're uploading, we can skip the upload entirely and
        # just reuse that blob.
        blob = util.checksum_with_progress(ctx.obj['CLIENT'], source)

    if not blob:
        artifact = util.upload_artifact_with_progress(
            ctx.obj['CLIENT'], 'upload-to-%s' % instance_ref, source, None)
    else:
        print('Recycling existing blob')
        artifact = ctx.obj['CLIENT'].blob_artifact(
            'upload-to-%s' % instance_ref, blob['uuid'], source_url=None)
    print('Created artifact %s' % artifact['uuid'])

    # The mode goes on the wire as a decimal string, which looks wrong
    # twice over and is not. It has to be a *string* because the server
    # declares mode as one and schema enforcement refuses an integer
    # before the handler runs (issue #428). It has to be *decimal*
    # because both readers parse a numeric mode with int(), base ten --
    # external_api/instance.py validates with int(mode) and the
    # sidechannel's ChmodCommand converts with int(cmd['mode']) before
    # handing the result to symbolicmode.chmod() -- so the octal
    # spelling a human would write, '644', is read as decimal 644, which
    # is 0o1204, and sets permissions nobody asked for. S_IMODE also
    # drops the file type bits that st_mode carries and chmod only ever
    # ignored.
    st = os.stat(source)
    ctx.obj['CLIENT'].instance_put_blob(
            instance_ref, artifact['blob_uuid'], destination,
            str(stat.S_IMODE(st.st_mode)),
            deadline_seconds=deadline, progress_timeout_seconds=progress_timeout)


@instance.command(name='execute', help='Execute a command on an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.argument('commandline', type=click.STRING)
@click.option('--deadline', type=click.INT, default=None,
              help='The wall clock budget in seconds for the in-guest agent operation '
              'which executes the command. This bounds the operation on the server; it is '
              'not how long this command waits. 0 disables this budget. Omit to use '
              'the server default.')
@click.pass_context
def instance_execute(ctx, instance_ref=None, commandline=None, deadline=None):
    _warn_if_timing_unsupported(ctx, {'--deadline': deadline})
    op = ctx.obj['CLIENT'].instance_execute(instance_ref, commandline, deadline_seconds=deadline)

    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(op, indent=4, sort_keys=True))
        return

    if '0' not in op.get('results', {}):
        print('Results not available.')
        sys.exit(1)

    if ctx.obj['OUTPUT'] == 'simple':
        format_string = '%s:%s'
        joiner_template = '\n%(file)s:'
    else:
        format_string = '%-14s: %s'
        joiner_template = '\n                '

    print(format_string % ('exit code', op['results']['0']['return-code']))

    joiner = joiner_template % {'file': 'stdout'}
    print(format_string %
          ('stdout', joiner.join(op['results']['0'].get('stdout', '').split('\n'))))

    joiner = joiner_template % {'file': 'stderr'}
    print(format_string %
          ('stderr', joiner.join(op['results']['0'].get('stderr', '').split('\n'))))


@instance.command(name='download', help='Download a file from an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.argument('source', type=click.Path())
@click.argument('destination', type=click.Path())
@click.option('--deadline', type=click.INT, default=None,
              help='The wall clock budget in seconds for the in-guest agent operation '
              'which fetches the file. This bounds the operation on the server; it is not '
              'how long this command waits. 0 disables this budget. Omit to use the '
              'server default.')
@click.option('--progress-timeout', type=click.INT, default=None,
              help='The number of seconds of no progress on the in-guest agent operation '
              'before it is considered stalled. 0 disables this budget. Omit to use the '
              'server default.')
@click.pass_context
def instance_download(ctx, instance_ref=None, source=None, destination=None,
                      deadline=None, progress_timeout=None):
    _warn_if_timing_unsupported(
        ctx, {'--deadline': deadline, '--progress-timeout': progress_timeout})
    op = ctx.obj['CLIENT'].instance_get(
        instance_ref, source, deadline_seconds=deadline, progress_timeout_seconds=progress_timeout)
    if '0' not in op.get('results', {}):
        print('Results not available.')
        sys.exit(1)

    blob_uuid = op['results']['0'].get('content_blob')
    if not blob_uuid:
        print('Results did not include content')
        sys.exit(1)

    with open(destination, 'wb') as f:
        for chunk in ctx.obj['CLIENT'].get_blob_data(blob_uuid):
            f.write(chunk)


@instance.command(name='screenshot',
                  help='Download a screenshot of the console of an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.argument('destination', type=click.Path())
@click.pass_context
def instance_screenshot(ctx, instance_ref=None, destination=None):
    with open(destination, 'wb') as f:
        for chunk in ctx.obj['CLIENT'].get_screenshot(instance_ref):
            f.write(chunk)


@instance.command(name='await',
                  help='Await an agent ready from the specified instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.pass_context
def instance_await(ctx, instance_ref=None):
    try:
        ctx.obj['CLIENT'].await_agent_ready(instance_ref)

    except apiclient.InstanceWillNeverBeReady as e:
        print('Instance will never be ready: %s' % e)
        sys.exit(1)


@instance.command(name='add-interface', help='Add a network interface to an instance')
@click.argument('instance_ref', type=click.STRING, shell_complete=_get_instances)
@click.option('-n', '--network', type=click.STRING,
              shell_complete=util.get_networks,
              help='A short form definition of a network to attach.')
@click.option('-f', '--floated', type=click.STRING, shell_complete=util.get_networks,
              help='As for --network, but with implied float of the interface.')
@click.option('-N', '--networkspec', type=click.STRING,
              help=_NETWORKSPEC_HELP)
@click.pass_context
def instance_add_interface(ctx, instance_ref=None, floated=None, network=None,
                           networkspec=None):
    requested = 0
    if network:
        requested += 1
    if floated:
        requested += 1
    if networkspec:
        requested += 1

    if requested == 0:
        print('Please specify an interface.')
        sys.exit(1)
    if requested > 1:
        print('Please specify only one interface.')
        sys.exit(1)

    netdesc = None
    if network:
        network_uuid, address = _parse_spec(network)
        netdesc = {
            'network_uuid': network_uuid,
            'macaddress': None,
            'model': 'virtio',
            'float': False
        }
        if address:
            netdesc['address'] = address

    elif floated:
        network_uuid, address = _parse_spec(floated)
        netdesc = {
            'network_uuid': network_uuid,
            'macaddress': None,
            'model': 'virtio',
            'float': True
        }
        if address:
            netdesc['address'] = address

    elif networkspec:
        netdesc = _parse_detailed_netspec(networkspec)

    ctx.obj['CLIENT'].add_instance_interface(instance_ref, netdesc)
