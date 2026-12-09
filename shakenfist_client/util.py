import hashlib
import os
import re
import sys
import time

import click
from tqdm import tqdm

from shakenfist_client import apiclient


# Strips terminal escape sequences (CSI, OSC, DCS, SOS, PM, APC, single-char
# Fe sequences) and C0/C1 control bytes other than \t \n \r. Used when
# rendering attacker-controlled bytes (e.g. VM console output) to a TTY,
# where untrusted escape sequences could rewrite the user's display, set
# the window title, or trigger paste-buffer manipulation.
_ANSI_ESCAPE_RE = re.compile(
    rb'\x1b(?:'
    rb'\[[0-?]*[ -/]*[@-~]'        # CSI
    rb'|\][^\x07\x1b]*(?:\x07|\x1b\\)'  # OSC, terminated by BEL or ST
    rb'|[PX^_][^\x1b]*\x1b\\'      # DCS, SOS, PM, APC, terminated by ST
    rb'|[ -/]*[0-~]'               # nF (intermediate*+final), Fp/Fe/Fs single
    rb')')

_C0_C1_STRIP_RE = re.compile(rb'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]')


def sanitize_terminal_bytes(data):
    """Remove escape sequences and unsafe control bytes from `data`.

    Accepts and returns bytes. Tabs, newlines, and carriage returns are
    preserved.
    """
    data = _ANSI_ESCAPE_RE.sub(b'', data)
    data = _C0_C1_STRIP_RE.sub(b'', data)
    return data


# Characters a terminal or a pager acts on which are outside the C0, DEL
# and C1 ranges, and so survive the ordinal test in printable().
#
# The bidirectional overrides and isolates are Trojan Source
# (CVE-2021-42574): they reorder what is displayed without changing what
# was sent, so a namespace name can be made to read as a different one,
# and an override left unterminated carries past the end of the field
# into the rest of the line. The line and paragraph separators are
# treated as line breaks by several pagers and editors, which is the
# record forging single_line exists to stop, spelled in a character the
# newline test does not see.
#
# Dropped outright in both modes, where newline and tab are kept in one
# of them: this client lays nothing out with these, so there is no
# caller whose output they belong in. The cost is that a metadata value
# holding genuine right-to-left prose no longer renders in the right
# order -- it renders as its stored character order instead, which is
# the trade this module makes everywhere, and --output json is the
# faithful mode. What this client renders is identifiers, scopes,
# states and operator-set metadata, so paying that for a name which
# cannot lie about itself is the right way round.
_UNICODE_DISPLAY_CONTROLS = frozenset(
    '\u202a\u202b\u202c\u202d\u202e'      # LRE RLE PDF LRO RLO
    '\u2066\u2067\u2068\u2069'             # LRI RLI FSI PDI
    '\u2028\u2029')                          # LINE / PARAGRAPH SEPARATOR


def printable(message, single_line=False):
    r"""message without the characters a terminal acts on rather than prints.

    Much of what this client renders is supplied by something other than
    the person reading it: a verification URI, a user code, an OAuth
    error and its description from a semi-trusted identity provider, and
    a namespace key's name, scopes and provenance from a cluster. An
    escape sequence in any of those would let the sender paint what it
    liked over the rest of the output, including a different URI to the
    one this client believes it printed.

    Newline and tab survive, because the messages here are laid out with
    them. Everything else below 0x20, DEL, and the C1 range go.

    single_line turns those two into spaces instead, for a caller which
    prints one record per line. There, a surviving newline is not a
    layout character but a second record: a key name of
    "evil\nkeyname" renders as what looks like another row of output,
    and a reader or a script has no way to tell it from one the cluster
    actually sent. Disarming an escape sequence and forging a record are
    different halves of the same threat, and the line-oriented output
    modes need both.

    The bytes equivalent is sanitize_terminal_bytes() above, which has a
    harder job: it is given a VM's console output, where a complete
    escape sequence has to be removed rather than merely disarmed. This
    one drops the characters a sequence is built from, so what is left is
    inert whatever it was.
    """
    text = ''.join(
        c for c in str(message)
        if c in '\n\t' or not (ord(c) < 0x20 or 0x7f <= ord(c) <= 0x9f
                               or c in _UNICODE_DISPLAY_CONTROLS))
    if single_line:
        return text.replace('\n', ' ').replace('\t', ' ')
    return text


def field(value):
    r"""A field of a command's output, rendered safely in any mode.

    The spelling every rendered field uses, and the reason it is here
    rather than in each command group: printable() moved to this module
    because two copies of an escaping rule is how one of them stops
    matching, and a per-module wrapper around it is the same bug one
    level up. #471 extends the rule to nine more command groups, which
    would otherwise be nine more copies of this line.

    A field is not prose. The rows a renderer prints are one record per
    line in the comma separated modes and one per cell in a table, so a
    surviving newline is not layout but a second record -- a key name of
    "evil\nkeyname" prints as a row the cluster never sent, and neither
    a reader nor a script can tell it from one that it did. printable()
    keeps newline and tab by default because the prose a login says to a
    person is laid out with them, which is the other kind of caller and
    the only one.

    The --json renderers call neither: json.dumps() with ensure_ascii at
    its default escapes every character outside 0x20-0x7e.
    """
    return printable(value, single_line=True)


# The spellings the API reads as a boolean. The server reads a caller's
# boolean with validation.declared_boolean(), which is keyed on
# marshmallow's fields.Boolean.truthy and .falsy sets, so these are
# those two sets written out. marshmallow is not a dependency of this
# client and taking one on to read two frozensets would be a larger
# change than the drift it would prevent; what keeps these honest is
# that the server pins its own copy with a test, and that an unknown
# spelling here is refused rather than guessed at.
#
# The case sensitivity is marshmallow's, not an omission: the word
# forms are accepted in lower case, Capitalised and UPPER CASE, and
# nothing else -- 'tRuE' is in neither set.
_API_TRUE = frozenset([
    '1', 't', 'T', 'true', 'True', 'TRUE', 'y', 'Y', 'yes', 'Yes', 'YES',
    'on', 'On', 'ON'])
_API_FALSE = frozenset([
    '0', 'f', 'F', 'false', 'False', 'FALSE', 'n', 'N', 'no', 'No', 'NO',
    'off', 'Off', 'OFF'])

# For an error message, in the order a person would try them.
API_BOOLEAN_HELP = ('true, yes, on, 1, t or y for true, and false, no, off, '
                    '0, f or n for false -- each also accepted Capitalised '
                    'or in UPPER CASE')


def spec_boolean(value):
    """Read a key=value spec's boolean the way the API reads it.

    Returns True or False for a spelling the API accepts, and None for
    anything else, which the caller must refuse rather than resolve. A
    spelling this client decided for itself is how ``float=yes`` came to
    mean false while the API, the ansible collection and the published
    schema all read it as true (issue #401).

    There is one boolean-valued spec key today, a netspec's ``float``.
    This is where the next one reads its value.
    """
    if isinstance(value, bool):
        return value
    if value in _API_TRUE:
        return True
    if value in _API_FALSE:
        return False
    return None


# The keys a shape may name, in the order a person describes a machine.
# Every one of them is typed as an integer by the API's shape schema, which
# is why parse_shape() knows the set at all -- see its docstring. The
# vocabulary the API publishes has two more keys which are deliberately not
# offered here: disk_spec, a list of disks, which cannot be written as one
# element of a comma separated key=value list, and affinity, a document a
# capacity hold refuses because a hold is booked on a node rather than
# against a rule.
SHAPE_KEYS = ('cpus', 'memory', 'disk', 'count')

# Written once and shared by every command which takes a shape, for the
# reason API_BOOLEAN_HELP is: a second wording of the same vocabulary is a
# second thing to correct when the vocabulary changes. The units are stated
# because they are the claim's own -- limit_memory_mb and limit_disk_gb --
# so a shape and a limit are denominated the same way in one command.
SHAPE_HELP = ('A shape, as a comma separated key=value list: cpus (vCPUs), '
              'memory (in megabytes), disk (in gigabytes, already summed) '
              'and count (how many of this shape, defaulting to one). May '
              'be given more than once, once per shape, eg. '
              '--shape \'cpus=4,memory=8192,disk=200,count=3\'')


def parse_shape(spec, param_hint='--shape'):
    """Read one shape from a comma separated key=value list.

    Returns the shape in the form the API takes it, with every value
    coerced to the integer the published shape schema types it as. The
    coercion is the point: a value read from a command line is always a
    string, and a string where the schema says integer is refused by the
    server as a malformed request rather than read as the number it spells.

    A malformed element, an unknown key and a value which is not an integer
    are all refused here rather than sent on. Which keys exist has to be
    known locally anyway, because that is how this function decides what to
    coerce, so naming the valid ones in the refusal costs nothing and is a
    better answer than the server's 400 -- its schema refuses an unknown
    key too, but it does so without saying what one could have written
    instead.

    Nothing beyond that is checked. Whether a shape is too large, whether
    the combination makes sense and whether it would fit are all the
    server's to answer, and a second opinion here could only disagree with
    the cluster the shape is actually being asked about.
    """
    shape = {}
    for elem in spec.split(','):
        s = elem.split('=')
        if len(s) != 2:
            raise click.BadParameter(
                'Error in shape - should be key=value: %s' % elem,
                param_hint=param_hint)

        key, value = s
        if key not in SHAPE_KEYS:
            raise click.BadParameter(
                '%s is not a shape key: use %s'
                % (key, ', '.join(SHAPE_KEYS)),
                param_hint=param_hint)

        try:
            shape[key] = int(value)
        except ValueError:
            raise click.BadParameter(
                '%s=%s is not an integer' % (key, value),
                param_hint=param_hint)

    return shape


def render_optional(d, key):
    """Render d[key] for display, distinguishing absent from empty.

    A key missing from the dict renders as 'n/a': an older server never sent
    it. A key present with a value of None renders as '-': the server sent it
    and has nothing to report. Anything else renders as the value itself.
    """
    if key not in d:
        return 'n/a'
    if d[key] is None:
        return '-'
    return d[key]


def filter_dict(d, allowed_keys):
    out = {}
    for key in allowed_keys:
        if key in d:
            out[key] = d[key]
    return out


def show_interface(ctx, interface, out=[]):
    if not interface:
        print('Interface not found')
        sys.exit(1)

    if not ctx.obj['CLIENT'].check_capability('interface-metadata'):
        metadata = {}
    else:
        metadata = ctx.obj['CLIENT'].get_interface_metadata(interface['uuid'])

    if ctx.obj['OUTPUT'] == 'json':
        if 'network_interfaces' not in out:
            out['network_interfaces'] = []

        out['network_interfaces'].append(
            filter_dict(
                interface, ['uuid', 'network_uuid', 'macaddr', 'order',
                            'ipv4', 'floating', 'model']))
        return

    if ctx.obj['OUTPUT'] == 'pretty':
        format_string = '    %-8s: %s'
        print(format_string % ('uuid', interface['uuid']))
        print(format_string % ('network', interface['network_uuid']))
        print(format_string % ('macaddr', interface['macaddr']))
        print(format_string % ('order', interface['order']))
        print(format_string % ('ipv4', interface.get('ipv4', '')))
        print(format_string % ('floating', interface.get('floating', '')))
        print(format_string % ('model', interface['model']))
    else:
        print('iface,%s,%s,%s,%s,%s,%s,%s'
              % (interface['uuid'], interface['network_uuid'],
                 interface['macaddr'], interface['order'], interface.get(
                     'ipv4', ''),
                 interface.get('floating', ''), interface['model']))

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


def get_client(ctx):
    client = None
    if hasattr(ctx, 'obj') and ctx.obj:
        client = ctx.obj.get('CLIENT')
    if not client:
        client = apiclient.Client(
            namespace=os.environ.get('SHAKENFIST_NAMESPACE'),
            key=os.environ.get('SHAKENFIST_KEY'),
            base_url=os.environ.get('SHAKENFIST_API_URL', 'http://localhost:13000'),
            async_strategy=os.environ.get('SHAKENFIST_ASYNC', 'pause')
        )
    return client


def get_networks(ctx, args, incomplete):
    networks = get_client(ctx).get_networks()
    choices = [n[key] for key in ['uuid', 'name'] for n in networks]
    return [arg for arg in choices if arg.startswith(incomplete)]


def checksum_with_progress(client, source):
    st = os.stat(source)
    with open(source, 'rb') as f:
        return checksum_with_progress_from_file_like_object(
            client, f, st.st_size)


def checksum_with_progress_from_file_like_object(client, source_file_object, size):
    sha512_hash = hashlib.sha512()
    with tqdm(total=size, unit='B', unit_scale=True,
              desc='Calculate checksum') as pbar:
        while d := source_file_object.read(4096):
            sha512_hash.update(d)
            pbar.update(len(d))

    print('Searching for a pre-existing blob with this hash...')
    return client.get_blob_by_sha512(sha512_hash.hexdigest())


def upload_artifact_with_progress(client, name, source, source_url,
                                  namespace=None, shared=False,
                                  artifact_type='image'):
    st = os.stat(source)
    with open(source, 'rb') as f:
        return upload_artifact_with_progress_file_like_object(
            client, name, f, st.st_size, source_url, namespace=namespace,
            shared=shared, artifact_type=artifact_type)


# artifact_type is carried through both helpers because they are the only
# callers of Client.upload_artifact() in this package, so without it the
# parameter is unreachable from anything but a direct apiclient call.
def upload_artifact_with_progress_file_like_object(
        client, name, source_file_object, size, source_url, namespace=None,
        shared=False, artifact_type='image'):
    # Refuse an artifact type this cluster cannot be told about before a
    # byte is transferred. Client.upload_artifact() checks it again on
    # the last line of this function, which is far too late to be of any
    # use to the caller: the file has crossed the network by then and the
    # upload it created is orphaned.
    client.verify_artifact_type(artifact_type)

    # We do not use send_upload_file because we want to hook in our own
    # progress bar.
    buffer_size = 4096
    upload = client.create_upload()
    total = 0
    retries = 0
    with tqdm(total=size, unit='B', unit_scale=True,
              desc='Uploading {} to {}'.format(upload['uuid'], upload['node'])) as pbar:
        while d := source_file_object.read(buffer_size):
            start_time = time.time()
            try:
                remote_total = client.send_upload(upload['uuid'], d)
                retries = 0
            except apiclient.APIException as e:
                retries += 1

                if retries > 5:
                    print('Repeated failures, aborting')
                    raise e

                print('Upload error, retrying...')
                client.truncate_upload(upload['uuid'], total)
                source_file_object.seek(total)
                buffer_size = 4096
                continue

            # We aim for each chunk to take three seconds to transfer. This is
            # partially because of the API timeout on the other end, but also
            # so that uploads don't appear to stall over very slow networks.
            # However, the buffer size must also always be between 4kb and 4mb.
            elapsed = time.time() - start_time
            buffer_size = int(buffer_size * 3.0 / elapsed)
            buffer_size = max(4 * 1024, buffer_size)
            buffer_size = min(2 * 1024 * 1024, buffer_size)

            sent = len(d)
            total += sent
            pbar.update(sent)

            if total != remote_total:
                print('Remote side has %d, we have sent %d!' % (remote_total, total))
                sys.exit(1)

    print('Creating artifact')
    artifact = client.upload_artifact(
        name, upload['uuid'], source_url=source_url, shared=shared,
        namespace=namespace, artifact_type=artifact_type)
    return artifact
