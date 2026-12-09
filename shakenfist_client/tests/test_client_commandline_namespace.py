import datetime
import json
from unittest import mock

import click
import testtools
from click.shell_completion import ShellComplete
from click.testing import CliRunner

from shakenfist_client import apiclient
from shakenfist_client.commandline import namespace as namespace_cmd


CLAIM = {
    'uuid': 'a-claim',
    'namespace': 'testspace',
    'state': 'created',
    'coverage_state': 'expired',
    'limit_cpus': 40,
    'limit_memory_mb': 81920,
    'limit_disk_gb': 2000,
    'used_cpus': 12,
    'used_memory_mb': 24576,
    'used_disk_gb': 600,
    'expires_at': 1755300000.0,
    'updated_at': 1755213600.0,
}


class NamespaceClaimCommandTestCase(testtools.TestCase):
    """Tests for ``sf-client namespace claim``."""

    def _invoke(self, args, output='pretty'):
        client = mock.MagicMock()
        client.get_namespace_claims.return_value = [CLAIM]
        client.get_namespace_claim.return_value = CLAIM
        client.create_namespace_claim.return_value = CLAIM
        client.update_namespace_claim.return_value = CLAIM
        client.delete_namespace_claim.return_value = CLAIM

        runner = CliRunner()
        result = runner.invoke(
            namespace_cmd.namespace, args,
            obj={'CLIENT': client, 'OUTPUT': output},
            catch_exceptions=False)
        return result, client

    def test_create_passes_every_dimension(self):
        result, client = self._invoke([
            'claim', 'create', 'testspace', '--cpus', '4', '--memory-mb',
            '4096', '--disk-gb', '40', '--expires-in', '3600'])

        self.assertEqual(0, result.exit_code)
        client.create_namespace_claim.assert_called_with(
            'testspace', 4, 4096, 40, 3600)

    def test_update_sends_only_what_was_named(self):
        # The server reads the body as a field mask, so an update which
        # names only an expiry must not carry limits read from anywhere
        # else -- that would turn a re-date into a resize.
        result, client = self._invoke([
            'claim', 'update', 'testspace', 'a-claim', '--expires-in', '60'])

        self.assertEqual(0, result.exit_code)
        client.update_namespace_claim.assert_called_with(
            'testspace', 'a-claim', limit_cpus=None, limit_memory_mb=None,
            limit_disk_gb=None, expires_in_seconds=60)

    def test_update_passes_the_dimensions_it_is_given(self):
        result, client = self._invoke([
            'claim', 'update', 'testspace', 'a-claim', '--cpus', '8'])

        self.assertEqual(0, result.exit_code)
        client.update_namespace_claim.assert_called_with(
            'testspace', 'a-claim', limit_cpus=8, limit_memory_mb=None,
            limit_disk_gb=None, expires_in_seconds=None)

    def test_show_does_not_merge_the_two_states(self):
        # state is the object's existence, coverage_state is whether the
        # claim covers placements. An expired claim is state created,
        # coverage_state expired, and a view which collapsed them would
        # hide the one thing an operator can act on.
        result, _ = self._invoke(['claim', 'show', 'testspace', 'a-claim'])

        self.assertEqual(0, result.exit_code)
        self.assertIn('state', result.output)
        self.assertIn('created', result.output)
        self.assertIn('coverage_state', result.output)
        self.assertIn('expired', result.output)

    def test_list_reports_both_states_and_the_drawdown(self):
        result, _ = self._invoke(['claim', 'list', 'testspace'],
                                 output='simple')

        self.assertEqual(0, result.exit_code)
        self.assertIn('coverage', result.output)
        self.assertIn('created', result.output)
        self.assertIn('expired', result.output)
        self.assertIn('12 / 40', result.output)

    def test_delete_asks_the_client_to_delete(self):
        result, client = self._invoke(
            ['claim', 'delete', 'testspace', 'a-claim'])

        self.assertEqual(0, result.exit_code)
        client.delete_namespace_claim.assert_called_with(
            'testspace', 'a-claim')

    def test_a_claim_with_no_expiry_renders_as_empty(self):
        # The point of the guard in _claim_expiry is that a null expiry
        # renders as nothing rather than crashing fromtimestamp() or
        # printing the string 'None' at an operator, so the empty string
        # is the thing worth asserting -- exit code 0 alone would pass
        # for either of the wrong answers.
        client = mock.MagicMock()
        client.get_namespace_claim.return_value = dict(CLAIM, expires_at=None)

        runner = CliRunner()
        result = runner.invoke(
            namespace_cmd.namespace,
            ['claim', 'show', 'testspace', 'a-claim'],
            obj={'CLIENT': client, 'OUTPUT': 'pretty'},
            catch_exceptions=False)

        self.assertEqual(0, result.exit_code)
        self.assertIn('expires_at         : \n', result.output)
        self.assertNotIn('None', result.output)

    def test_claim_expiry_renders_a_timestamp(self):
        # The other half of the same helper: a real expiry has to come
        # out as a readable local time, not as the raw unix float.
        rendered = namespace_cmd._claim_expiry(CLAIM)

        self.assertEqual(
            str(datetime.datetime.fromtimestamp(CLAIM['expires_at'])),
            rendered)
        self.assertNotIn('1755300000', rendered)

    def test_claim_expiry_is_empty_when_the_expiry_is_null(self):
        self.assertEqual('', namespace_cmd._claim_expiry(
            dict(CLAIM, expires_at=None)))

    def test_show_renders_the_expiry_it_was_given(self):
        result, _ = self._invoke(['claim', 'show', 'testspace', 'a-claim'])

        self.assertEqual(0, result.exit_code)
        self.assertIn(
            str(datetime.datetime.fromtimestamp(CLAIM['expires_at'])),
            result.output)

    def test_update_with_no_options_does_not_call_the_server(self):
        # The CLI knows the user named nothing, so it says which options
        # they could have used rather than spending a round trip on the
        # server's 400. The library layer deliberately still sends the
        # empty body -- that behaviour is asserted in the apiclient tests.
        result, client = self._invoke(
            ['claim', 'update', 'testspace', 'a-claim'])

        self.assertEqual(1, result.exit_code)
        self.assertIn('--cpus', result.output)
        self.assertIn('--expires-in', result.output)
        client.update_namespace_claim.assert_not_called()

    def test_create_prints_the_new_claim_uuid(self):
        result, _ = self._invoke([
            'claim', 'create', 'testspace', '--cpus', '4', '--memory-mb',
            '4096', '--disk-gb', '40', '--expires-in', '3600'])

        self.assertEqual(0, result.exit_code)
        self.assertEqual('a-claim', result.output.strip())

    def test_json_output_is_the_claim_the_server_sent(self):
        # The json mode is what scripts consume, so it has to be the
        # server's payload rather than anything this CLI rearranged.
        result, _ = self._invoke(['claim', 'show', 'testspace', 'a-claim'],
                                 output='json')

        self.assertEqual(0, result.exit_code)
        self.assertEqual(CLAIM, json.loads(result.output))

    def test_list_of_no_claims_renders_a_header_and_nothing_else(self):
        client = mock.MagicMock()
        client.get_namespace_claims.return_value = []

        runner = CliRunner()
        result = runner.invoke(
            namespace_cmd.namespace, ['claim', 'list', 'testspace'],
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)

        self.assertEqual(0, result.exit_code)
        self.assertEqual(','.join(namespace_cmd.CLAIM_COLUMNS),
                         result.output.strip())


class NamespaceKeyRenderingTestCase(testtools.TestCase):
    """What a cluster sends is not printed to a terminal unexamined.

    Every field this command group renders comes from the cluster: a
    namespace's name and state, its metadata keys and values, its full
    trust list, a key's name, scopes and provenance, an event's node,
    message and extra, and a claim's identifiers and states. Provenance
    carries sub, jti and claims from an identity token, so the furthest
    upstream of it is a semi-trusted identity provider; metadata is
    free-form text written by whoever can set it on the namespace, which
    makes it the most attacker-influenceable of them. All of them go
    through namespace._field(), in every verb and all three output modes
    -- there is no field here which is prose, so the module has one rule
    rather than a boundary to remember.

    The boundary which does exist is the module: the other nine command
    groups render cluster-supplied fields raw, which is #471 rather than
    something grown onto this change. auth.py is done, by the same
    rule.

    Two halves to the threat, and the escaping only covers one. An
    escape sequence paints over the rest of the output; a newline forges
    a record the cluster never sent, which is why _field() drops the
    layout characters util.printable() keeps by default. The JSON mode
    needs neither: json.dumps() escapes a control character rather than
    emitting it.

    Not covered, and deliberately: a comma in a field still shifts the
    columns of the comma separated modes, which have never been quoted
    CSV. That is a property of the format rather than of the value, so
    it is #472 and not this: read --output json where a field might
    contain a comma.
    """

    HOSTILE = 'key\x1b[2Jcleared'
    # What survives: the escape character goes and the rest of the
    # sequence stays as the inert text it now is. printable() drops the
    # characters a sequence is built from rather than matching sequences,
    # so there is nothing for a novel one to be spelled around.
    DISARMED = 'key[2Jcleared'

    def _show(self, keys, output='pretty', name='testspace',
              metadata=None, trust=None):
        client = mock.MagicMock()
        client.get_namespace.return_value = {
            'name': name, 'state': 'created',
            'keys': [k['key_name'] for k in keys],
            'metadata': metadata or {}, 'trust': trust or {},
        }
        client.get_namespace_keys.return_value = keys

        runner = CliRunner()
        result = runner.invoke(
            namespace_cmd.namespace, ['show', 'testspace'],
            obj={'CLIENT': client, 'OUTPUT': output},
            catch_exceptions=False)
        self.assertEqual(0, result.exit_code, result.output)
        return result.output

    def _list(self, namespaces, output='pretty'):
        client = mock.MagicMock()
        client.get_namespaces.return_value = namespaces

        runner = CliRunner()
        result = runner.invoke(
            namespace_cmd.namespace, ['list'],
            obj={'CLIENT': client, 'OUTPUT': output},
            catch_exceptions=False)
        self.assertEqual(0, result.exit_code, result.output)
        return result.output

    def _key(self, **overrides):
        key = {'key_name': 'ordinary', 'expiry': None, 'scopes': []}
        key.update(overrides)
        return key

    def test_an_escape_in_a_key_name_does_not_reach_the_terminal(self):
        for output in ('pretty', 'simple'):
            printed = self._show([self._key(key_name=self.HOSTILE)],
                                 output=output)
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_an_escape_in_a_scope_does_not_reach_the_terminal(self):
        printed = self._show(
            [self._key(scopes=['blob.read', 'x\x1b[2Jy'])])
        self.assertNotIn('\x1b', printed)

    def test_an_escape_in_provenance_does_not_reach_the_terminal(self):
        # The string branch, which returns what the server sent. The
        # dict branch is safe because json.dumps renders a control
        # character as printable characters.
        printed = self._show(
            [self._key(provenance='source: \x1b[2Jlogin')])
        self.assertNotIn('\x1b', printed)

    def test_a_newline_in_a_key_name_does_not_forge_a_record(self):
        # The comma separated mode prints one record per line, so a
        # newline which survived would print as a second row -- and a
        # script reading it could not tell it from one the cluster
        # actually sent. printable() keeps newlines for the login prose
        # it was written for; _field() is the spelling a record uses.
        printed = self._show(
            [self._key(key_name='evil\nkeyname')], output='simple')

        rows = [line for line in printed.splitlines()
                if line.startswith('keyname,')]
        self.assertEqual(['keyname,name,expiry,scopes',
                          'keyname,evil keyname,,'], rows, printed)

    def test_a_newline_in_metadata_does_not_forge_a_record(self):
        # Metadata is free-form text written by whoever can set it on
        # the namespace, which makes it the most attacker-influenceable
        # field rendered here -- and an administrator reading a tenant's
        # namespace is exactly the person being shown it.
        printed = self._show([], output='simple',
                             metadata={'note': 'first\nmetadata,forged,row'})

        rows = [line for line in printed.splitlines()
                if line.startswith('metadata,')]
        self.assertEqual(['metadata,key,value',
                          'metadata,note,first metadata,forged,row'], rows)

    def test_an_escape_in_metadata_does_not_reach_the_terminal(self):
        for output in ('pretty', 'simple'):
            printed = self._show([], output=output,
                                 metadata={self.HOSTILE: self.HOSTILE})
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_an_escape_in_the_namespace_record_does_not_reach_the_terminal(self):
        # name, state and the full trust list are cluster supplied in
        # exactly the way a key name is.
        for output in ('pretty', 'simple'):
            printed = self._show([], output=output, name=self.HOSTILE,
                                 trust={'full': [self.HOSTILE]})
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_the_namespace_listing_is_escaped_too(self):
        # The same fields, in the other verb. A listing is what an
        # administrator runs first, so it is the first opportunity a
        # hostile namespace name gets.
        for output in ('pretty', 'simple'):
            printed = self._list(
                [{'name': self.HOSTILE, 'state': 'created',
                  'trust': {'full': [self.HOSTILE]}}], output=output)
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_a_newline_in_a_listed_namespace_does_not_forge_a_record(self):
        printed = self._list(
            [{'name': 'evil\nname', 'state': 'created',
              'trust': {'full': []}}], output='simple')

        self.assertEqual(['name,state', 'evil name,created'],
                         printed.strip().splitlines(), printed)

    def _invoke(self, args, output='pretty', **returns):
        client = mock.MagicMock()
        for name, value in returns.items():
            getattr(client, name).return_value = value

        runner = CliRunner()
        result = runner.invoke(
            namespace_cmd.namespace, args,
            obj={'CLIENT': client, 'OUTPUT': output},
            catch_exceptions=False)
        self.assertEqual(0, result.exit_code, result.output)
        return result.output

    def test_the_metadata_verb_is_escaped_like_the_namespace_record(self):
        # The same field, rendered by a second verb. Escaping it in
        # "namespace show" and not here would be the rule holding in one
        # place and not the other, which is how the next reader learns
        # the wrong one.
        for output in ('pretty', 'simple'):
            printed = self._invoke(
                ['get-metadata', 'testspace'], output=output,
                get_namespace_metadata={self.HOSTILE: self.HOSTILE})
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_an_event_is_escaped(self):
        # An event's message and extra are written by a cluster daemon
        # and its node by whatever the node calls itself, so all three
        # are as cluster supplied as a key name is.
        for output in ('pretty', 'simple'):
            printed = self._invoke(
                ['events', 'testspace'], output=output,
                get_namespace_events=[
                    {'timestamp': 1755300000.0, 'fqdn': self.HOSTILE,
                     'duration': 1, 'message': self.HOSTILE,
                     'extra': self.HOSTILE}])
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_a_claim_listing_is_escaped(self):
        for output in ('pretty', 'simple'):
            claim = dict(CLAIM, uuid=self.HOSTILE, state=self.HOSTILE)
            printed = self._invoke(
                ['claim', 'list', 'testspace'], output=output,
                get_namespace_claims=[claim])
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_a_claim_record_is_escaped(self):
        for output in ('pretty', 'simple'):
            printed = self._invoke(
                ['claim', 'show', 'testspace', 'a-claim'], output=output,
                get_namespace_claim=dict(CLAIM, state=self.HOSTILE))
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_a_created_claim_prints_an_escaped_uuid(self):
        # The one field this verb prints outside the JSON mode, and the
        # only one in the module which was reaching the terminal raw.
        # Scripts read it with $(...), which makes it the worst place for
        # a value to forge a line of its own.
        printed = self._invoke(
            ['claim', 'create', 'testspace', '--cpus', '4',
             '--memory-mb', '1024', '--disk-gb', '10',
             '--expires-in', '3600'], output='simple',
            create_namespace_claim=dict(CLAIM, uuid=self.HOSTILE))
        self.assertNotIn('\x1b', printed)
        self.assertIn(self.DISARMED, printed)

    def test_an_event_duration_is_escaped_like_the_fields_beside_it(self):
        """A number on the wire is still a cluster-supplied field.

        The schema sends a float, so this renders identically for every
        event a cluster actually sends. It is here because the rule this
        class states is that every field goes through _field(), and a
        field whose escaping rests on the sender choosing to send a
        number is not covered by it -- the node, message and extra
        beside it in the same row are no more structured than this.
        """
        for output in ('pretty', 'simple'):
            printed = self._invoke(
                ['events', 'testspace'], output=output,
                get_namespace_events=[
                    {'timestamp': 1755300000.0, 'fqdn': 'node1',
                     'duration': self.HOSTILE, 'message': 'started',
                     'extra': ''}])
            self.assertNotIn('\x1b', printed, output)
            self.assertIn(self.DISARMED, printed, output)

    def test_the_provenance_object_is_neutralised_by_json_dumps(self):
        """Why the dict branch of _key_provenance() needs no _field().

        json.dumps() with ensure_ascii at its default escapes every
        character outside 0x20-0x7e, which is the whole of C0, DEL and
        C1 -- so the branch which renders a provenance object has an
        encoder in front of it doing the same job. Pinned here because
        the alternative is a reader re-deriving it from the stdlib, and
        DEL in particular looks like an exception to the rule when read
        as ">= 0x20".
        """
        hostile = {'sub': 'user\x1b[2Jcleared', 'jti': 'id\x7fdel',
                   'nested': ['a\x9fb', 'c\x00d']}
        printed = self._invoke(
            ['show', 'testspace'], output='pretty',
            get_namespace={'name': 'testspace', 'state': 'created',
                           'keys': ['ordinary'], 'metadata': {}, 'trust': {}},
            get_namespace_keys=[self._key(provenance=hostile)])
        for char in ('\x1b', '\x7f', '\x9f', '\x00'):
            self.assertNotIn(char, printed, repr(char))
        self.assertIn('u001b', printed)
        self.assertIn('u007f', printed)

    def test_the_provenance_string_fallback_is_escaped(self):
        # The branch the schema does not exercise, where there is no
        # encoder in front of the value at all.
        printed = self._invoke(
            ['show', 'testspace'], output='pretty',
            get_namespace={'name': 'testspace', 'state': 'created',
                           'keys': ['ordinary'], 'metadata': {}, 'trust': {}},
            get_namespace_keys=[self._key(provenance=self.HOSTILE)])
        self.assertNotIn('\x1b', printed)
        self.assertIn(self.DISARMED, printed)

    def test_the_metadata_verb_emits_parseable_json(self):
        """The mode the escaping documentation sends a reader to.

        The comma separated modes are not quoted CSV, so a field holding
        a comma shifts every column after it (#472), and the documented
        answer is --output json. This verb returned the metadata instead
        of printing it, and click discards a command's return value in
        standalone mode -- so for the one field most likely to hold a
        comma, the documented answer emitted nothing at all.

        Asserted by parsing rather than by matching text: what the
        documentation promises is a document something else can read,
        and the escaping deliberately does not apply here because
        json.dumps() does that job.
        """
        hostile = {'note': 'a,b\nc\td', self.HOSTILE: self.HOSTILE}
        printed = self._invoke(
            ['get-metadata', 'testspace'], output='json',
            get_namespace_metadata=hostile)

        self.assertEqual(hostile, json.loads(printed))
        self.assertNotIn('\x1b[2J', json.loads(printed)['note'])

    def test_the_metadata_column_is_measured_after_escaping(self):
        """A stripped character must not shift the column beside it.

        The pretty block aligns the values on the longest escaped key.
        Measuring the keys before escaping would leave the widths one
        column too wide per character removed -- which no assertion
        about escaping would catch, because the escaping itself would
        still be correct.
        """
        printed = self._show([], output='pretty',
                             metadata={self.HOSTILE: 'v', 'kb': 'w'})

        # The hostile key escapes one character shorter than it arrived,
        # so measuring before escaping pads every row one column too
        # wide. Both rows align, and on the escaped width: four spaces
        # of indent plus len(DISARMED).
        rows = [line for line in printed.splitlines()
                if line.startswith('    ') and ': ' in line]
        self.assertEqual(2, len(rows), printed)
        self.assertEqual({4 + len(self.DISARMED)},
                         {row.index(': ') for row in rows}, printed)

    def test_a_bidi_override_in_a_rendered_field_does_not_reach_the_terminal(self):
        # Trojan Source in the field a tenant controls. Covered at the
        # helper too, but a renderer which stopped calling the helper
        # would pass that test and fail this one.
        for output in ('pretty', 'simple'):
            printed = self._show(
                [self._key(key_name='admin\u202eresu')], output=output,
                metadata={'note': 'a\u2028b'})
            self.assertNotIn('\u202e', printed, output)
            self.assertNotIn('\u2028', printed, output)
            self.assertIn('adminresu', printed, output)

    def test_the_names_only_fallback_is_escaped_too(self):
        # An older cluster cannot answer the metadata call, so the bare
        # name list is what gets printed -- and it is cluster supplied
        # in exactly the same way.
        client = mock.MagicMock()
        client.get_namespace.return_value = {
            'name': 'testspace', 'state': 'created',
            'keys': [self.HOSTILE], 'metadata': {}, 'trust': {},
        }
        client.get_namespace_keys.side_effect = apiclient.IncapableException()

        for output in ('pretty', 'simple'):
            runner = CliRunner()
            result = runner.invoke(
                namespace_cmd.namespace, ['show', 'testspace'],
                obj={'CLIENT': client, 'OUTPUT': output},
                catch_exceptions=False)
            self.assertEqual(0, result.exit_code, result.output)
            self.assertNotIn('\x1b', result.output, output)
            self.assertIn(self.DISARMED, result.output, output)


class ClaimCompletionTestCase(testtools.TestCase):
    """Tests for claim uuid shell completion.

    click calls a shell_complete callback as (ctx, param, incomplete),
    so the namespace has to come out of the partially parsed context --
    the second argument is a click Parameter and has no arguments in it.
    """

    def _ctx(self, params):
        client = mock.MagicMock()
        client.get_namespace_claims.return_value = [
            {'uuid': 'aaaa-claim'}, {'uuid': 'bbbb-claim'}]
        ctx = mock.MagicMock()
        ctx.obj = {'CLIENT': client}
        ctx.params = params
        return ctx, client

    def test_claims_of_the_named_namespace_are_offered(self):
        ctx, client = self._ctx({'namespace': 'testspace'})

        self.assertEqual(
            ['aaaa-claim', 'bbbb-claim'],
            namespace_cmd._get_claims(ctx, mock.sentinel.param, ''))
        client.get_namespace_claims.assert_called_with('testspace')

    def test_completion_is_filtered_by_what_was_typed(self):
        ctx, _ = self._ctx({'namespace': 'testspace'})

        self.assertEqual(
            ['bbbb-claim'],
            namespace_cmd._get_claims(ctx, mock.sentinel.param, 'bb'))

    def test_no_namespace_yet_asks_the_server_nothing(self):
        # The namespace is the argument before this one, so it is absent
        # while the user is still typing it. There is nothing to list,
        # and no useful request to make.
        ctx, client = self._ctx({})

        self.assertEqual(
            [], namespace_cmd._get_claims(ctx, mock.sentinel.param, ''))
        client.get_namespace_claims.assert_not_called()

    def test_completion_works_through_click(self):
        # The tests above hand _get_claims a context they built, so they
        # would pass even if click never populated ctx.params with the
        # namespace. This one drives click's own completion machinery,
        # which is the thing that has to hold.
        client = mock.MagicMock()
        client.get_namespace_claims.return_value = [
            {'uuid': 'aaaa-claim'}, {'uuid': 'bbbb-claim'}]

        @click.group()
        @click.pass_context
        def cli(ctx):
            ctx.obj = {'CLIENT': client}

        cli.add_command(namespace_cmd.namespace)

        completer = ShellComplete(
            cli, {'obj': {'CLIENT': client}}, 'sf-client', '_SF_COMPLETE')
        completions = completer.get_completions(
            ['namespace', 'claim', 'show', 'testspace'], '')

        self.assertEqual(['aaaa-claim', 'bbbb-claim'],
                         [c.value for c in completions])
        client.get_namespace_claims.assert_called_with('testspace')


EVENTS = [
    {'timestamp': 1755213600.0, 'fqdn': 'sf-1', 'duration': None,
     'message': 'claim created', 'extra': {'a': 1}},
    {'timestamp': 1755213700.0, 'fqdn': 'sf-2', 'duration': 1.5,
     'message': 'claim updated'},
]


class NamespaceEventsCommandTestCase(testtools.TestCase):
    """Tests for the events commands."""

    def _invoke(self, args, output='pretty', incapable=False):
        client = mock.MagicMock()
        client.get_namespace_events.return_value = [dict(e) for e in EVENTS]
        client.get_namespace_claim_events.return_value = [dict(e) for e in EVENTS]
        if incapable:
            client.get_namespace_events.side_effect = apiclient.IncapableException('no events')
            client.get_namespace_claim_events.side_effect = apiclient.IncapableException('no events')

        runner = CliRunner()
        result = runner.invoke(
            namespace_cmd.namespace, args,
            obj={'CLIENT': client, 'OUTPUT': output},
            catch_exceptions=False)
        return result, client

    def test_namespace_events_passes_filters(self):
        result, client = self._invoke(['events', 'testspace', '-t', 'audit', '-l', '5'])

        self.assertEqual(0, result.exit_code)
        client.get_namespace_events.assert_called_with(
            'testspace', event_type='audit', limit=5)

    def test_claim_events_passes_filters(self):
        result, client = self._invoke(['claim', 'events', 'testspace', 'a-claim', '-l', '5'])

        self.assertEqual(0, result.exit_code)
        client.get_namespace_claim_events.assert_called_with(
            'testspace', 'a-claim', event_type=None, limit=5)

    def test_pretty(self):
        for args in (['events', 'testspace'], ['claim', 'events', 'testspace', 'a-claim']):
            result, _ = self._invoke(args)
            self.assertEqual(0, result.exit_code)
            self.assertIn('timestamp', result.output)
            self.assertIn('sf-1', result.output)
            self.assertIn('claim updated', result.output)

    def test_simple(self):
        for args in (['events', 'testspace'], ['claim', 'events', 'testspace', 'a-claim']):
            result, _ = self._invoke(args, output='simple')
            lines = result.output.splitlines()
            self.assertEqual('timestamp,node,duration,message,extra', lines[0])
            self.assertEqual(3, len(lines))
            self.assertIn(',sf-1,None,claim created,', lines[1])
            self.assertTrue(lines[2].endswith(',sf-2,1.5,claim updated,'))

    def test_json(self):
        for args in (['events', 'testspace'], ['claim', 'events', 'testspace', 'a-claim']):
            result, _ = self._invoke(args, output='json')
            self.assertEqual(EVENTS, json.loads(result.output))

    def test_incapable_exits_with_message(self):
        for args in (['events', 'testspace'], ['claim', 'events', 'testspace', 'a-claim']):
            result, _ = self._invoke(args, incapable=True)
            self.assertEqual(1, result.exit_code)
            self.assertIn('no events', result.output)


class ClaimShowPeakTestCase(testtools.TestCase):
    """Tests for the peak_used_* lines of ``sf-client namespace claim show``."""

    def _show(self, claim, output='pretty'):
        client = mock.MagicMock()
        client.get_namespace_claim.return_value = claim
        result = CliRunner().invoke(
            namespace_cmd.namespace, ['claim', 'show', 'testspace', 'a-claim'],
            obj={'CLIENT': client, 'OUTPUT': output}, catch_exceptions=False)
        self.assertEqual(0, result.exit_code)
        return result.output.splitlines()

    def test_peak_values_follow_matching_used_line(self):
        claim = dict(CLAIM, peak_used_cpus=30, peak_used_memory_mb=0,
                     peak_used_disk_gb=500)
        lines = self._show(claim, output='simple')
        self.assertIn('peak_used_cpus:30', lines)
        self.assertIn('peak_used_memory_mb:0', lines)
        self.assertEqual('used_cpus:12', lines[lines.index('peak_used_cpus:30') - 1])
        self.assertEqual('used_disk_gb:600', lines[lines.index('peak_used_disk_gb:500') - 1])

    def test_missing_peak_keys_render_na(self):
        lines = self._show(CLAIM, output='simple')
        for key in ('peak_used_cpus', 'peak_used_memory_mb', 'peak_used_disk_gb'):
            self.assertIn('%s:n/a' % key, lines)

    def test_none_peak_keys_render_dash(self):
        claim = dict(CLAIM, peak_used_cpus=None, peak_used_memory_mb=None,
                     peak_used_disk_gb=None)
        lines = self._show(claim, output='simple')
        for key in ('peak_used_cpus', 'peak_used_memory_mb', 'peak_used_disk_gb'):
            self.assertIn('%s:-' % key, lines)


def _claim_uuid(n):
    return '00000000-0000-4000-8000-%012d' % n


def cluster_claims():
    """Claims across namespaces, shaped like the server's admin_claims_get_example."""
    return [
        {'uuid': _claim_uuid(193), 'state': 'created', 'namespace': 'ci', 'limit_cpus': 40,
         'limit_memory_mb': 81920, 'limit_disk_gb': 2000, 'used_cpus': 12, 'used_memory_mb': 24576,
         'used_disk_gb': 600, 'coverage_state': 'active', 'expires_at': 1793491200.0},
        {'uuid': _claim_uuid(194), 'state': 'deleted', 'namespace': 'ci', 'limit_cpus': 8,
         'limit_memory_mb': 16384, 'limit_disk_gb': 200, 'used_cpus': 0, 'used_memory_mb': 0,
         'used_disk_gb': 0, 'coverage_state': 'active', 'expires_at': None},
        {'uuid': _claim_uuid(195), 'state': 'created', 'namespace': 'batch', 'limit_cpus': 16,
         'limit_memory_mb': 32768, 'limit_disk_gb': 500, 'used_cpus': 0, 'used_memory_mb': 0,
         'used_disk_gb': 0, 'coverage_state': 'expired', 'expires_at': 1792540800.0},
    ]


class ClaimListAllTestCase(testtools.TestCase):
    """Tests for ``sf-client namespace claim list --all`` and ``--coverage``."""

    def _list(self, args, output='pretty', incapable=False):
        client = mock.MagicMock()
        client.get_namespace_claims.return_value = [CLAIM]
        client.get_cluster_claims.return_value = cluster_claims()
        if incapable:
            client.get_cluster_claims.side_effect = apiclient.IncapableException('no cluster claims')
        result = CliRunner().invoke(
            namespace_cmd.namespace, ['claim', 'list'] + args,
            obj={'CLIENT': client, 'OUTPUT': output}, catch_exceptions=False)
        return result, client

    def test_all_leads_with_namespace_and_keeps_both_states(self):
        result, client = self._list(['--all'], output='simple')
        self.assertEqual(0, result.exit_code)
        client.get_cluster_claims.assert_called_once_with(coverage_state=None)
        client.get_namespace_claims.assert_not_called()
        lines = result.output.splitlines()
        self.assertEqual(','.join(['namespace'] + namespace_cmd.CLAIM_COLUMNS), lines[0])
        self.assertEqual(['ci', _claim_uuid(193), 'created', 'active', '12 / 40', '24576 / 81920',
                          '600 / 2000', str(datetime.datetime.fromtimestamp(1793491200.0))],
                         lines[1].split(','))
        self.assertEqual(['ci', _claim_uuid(194), 'deleted', 'active', '0 / 8', '0 / 16384', '0 / 200', ''],
                         lines[2].split(','))
        self.assertEqual(['batch', 'created', 'expired'], [lines[3].split(',')[i] for i in (0, 2, 3)])

    def test_all_pretty_has_a_namespace_column(self):
        result, _ = self._list(['--all'])
        self.assertEqual(0, result.exit_code)
        header = result.output.splitlines()[1]
        self.assertEqual(['namespace'] + namespace_cmd.CLAIM_COLUMNS,
                         [cell.strip() for cell in header.strip('|').split('|')])
        self.assertEqual(['ci', 'ci', 'batch'],
                         [line.strip('|').split('|')[0].strip() for line in result.output.splitlines()[3:6]])

    def test_all_json_is_the_payload(self):
        result, _ = self._list(['--all'], output='json')
        self.assertEqual(cluster_claims(), json.loads(result.output))

    def test_one_namespace_has_no_namespace_column(self):
        result, client = self._list(['testspace'], output='simple')
        self.assertEqual(0, result.exit_code)
        client.get_namespace_claims.assert_called_once_with('testspace')
        client.get_cluster_claims.assert_not_called()
        self.assertEqual(','.join(namespace_cmd.CLAIM_COLUMNS), result.output.splitlines()[0])

    def test_coverage_is_passed_to_the_server(self):
        for coverage in ('active', 'expired'):
            result, client = self._list(['--all', '--coverage', coverage])
            self.assertEqual(0, result.exit_code)
            client.get_cluster_claims.assert_called_once_with(coverage_state=coverage)

    def test_unknown_coverage_is_a_usage_error(self):
        result, client = self._list(['--all', '--coverage', 'dormant'])
        self.assertEqual(2, result.exit_code)
        client.get_cluster_claims.assert_not_called()

    def test_coverage_without_all_is_a_usage_error(self):
        result, client = self._list(['testspace', '--coverage', 'active'])
        self.assertEqual(2, result.exit_code)
        self.assertIn('--coverage needs --all', result.output)
        client.get_namespace_claims.assert_not_called()

    def test_exactly_one_of_namespace_and_all(self):
        for args in ([], ['testspace', '--all']):
            result, client = self._list(args)
            self.assertEqual(2, result.exit_code, args)
            self.assertIn('Give exactly one of NAMESPACE and --all.', result.output)
            client.get_namespace_claims.assert_not_called()
            client.get_cluster_claims.assert_not_called()

    def test_incapable_exits_1(self):
        result, _ = self._list(['--all'], incapable=True)
        self.assertEqual(1, result.exit_code)
        self.assertEqual('no cluster claims\n', result.output)


class NamespaceShowKeysTestCase(testtools.TestCase):
    """Tests for the key listing in ``sf-client namespace show``."""

    HEADER = 'keyname,name,expiry,scopes'
    NS = {'name': 'testspace', 'state': 'created', 'keys': ['live']}
    DETAIL = [
        {'namespace': 'testspace', 'key_name': 'live', 'uuid': 'u1',
         'expiry': None, 'scopes': ['cluster-admin']},
        {'namespace': 'testspace', 'key_name': 'old', 'uuid': 'u2',
         'expiry': 1755300000.0, 'scopes': []}]

    def _invoke(self, output, capable=True, detail=None):
        client = mock.MagicMock()
        client.get_namespace.return_value = dict(self.NS)
        client.check_capability.return_value = capable
        if capable:
            client.get_namespace_keys.return_value = (
                self.DETAIL if detail is None else detail)
        else:
            # The gate is the library's now, so this is what an older
            # cluster actually does to the command.
            client.get_namespace_keys.side_effect = apiclient.IncapableException(
                'Cluster does not support reading namespace key metadata')

        result = CliRunner().invoke(
            namespace_cmd.namespace, ['show', 'testspace'],
            obj={'CLIENT': client, 'OUTPUT': output}, catch_exceptions=False)
        return result, client

    def test_pretty_shows_expired_keys_and_scopes(self):
        result, client = self._invoke('pretty')
        # The capability gate is the library's, so what the command owes
        # is the call itself; refusing it is tested in the apiclient suite.
        client.get_namespace_keys.assert_called_once_with('testspace')
        self.assertIn('old', result.output)
        self.assertIn('cluster-admin', result.output)
        self.assertNotIn('provenance', result.output)

    def test_pretty_marks_an_expired_key(self):
        result, _ = self._invoke('pretty')
        self.assertIn('(expired)', result.output)
        # The live key never expires, so only one row is marked.
        self.assertEqual(1, result.output.count('(expired)'))

    def test_pretty_shows_provenance_when_served(self):
        detail = [dict(self.DETAIL[0], provenance={'sub': 'abc'})]
        result, _ = self._invoke('pretty', detail=detail)
        self.assertIn('provenance', result.output)
        self.assertIn('"sub": "abc"', result.output)

    def test_pretty_falls_back_without_capability(self):
        # The library refuses, and the command treats that as a reason to
        # print what the namespace record does carry rather than as an
        # error, which is the whole point of keeping the bare list.
        result, client = self._invoke('pretty', capable=False)
        client.get_namespace_keys.assert_called_once_with('testspace')
        self.assertIn('Key Names:', result.output)
        self.assertIn('live', result.output)
        self.assertNotIn('Keys:', result.output)

    def test_machine_readable_rows(self):
        result, _ = self._invoke('simple')
        self.assertIn('keyname,live,,cluster-admin\n', result.output)
        self.assertIn('keyname,old,', result.output)

    def test_machine_readable_omits_provenance(self):
        detail = [dict(self.DETAIL[0], provenance={'sub': 'abc', 'jti': 'd'})]
        result, _ = self._invoke('simple', detail=detail)

        self.assertIn('keyname,live,,cluster-admin\n', result.output)
        # Assert the shape rather than the absence of a short substring,
        # which a field or namespace named 'subnet' would break.
        self.assertNotIn('"sub":', result.output)
        rows = [line for line in result.output.splitlines()
                if line.startswith('keyname,') and line != self.HEADER]
        self.assertNotEqual([], rows)
        for row in rows:
            self.assertEqual(4, len(row.split(',')), row)

    def test_a_missing_expiry_is_not_rendered_as_never(self):
        # Both fields are part of the capability this listing is gated
        # on, so a server which stopped sending one is a fault to
        # surface rather than something to render as an empty cell --
        # which in this table would read as "never expires".
        detail = [{'namespace': 'testspace', 'key_name': 'live',
                   'uuid': 'u1', 'scopes': []}]
        self.assertRaises(KeyError, self._invoke, 'pretty', detail=detail)

    def test_a_null_provenance_renders_empty_not_null(self):
        detail = [dict(self.DETAIL[0], provenance=None)]
        result, _ = self._invoke('pretty', detail=detail)
        self.assertIn('provenance', result.output)
        self.assertNotIn('null', result.output)

    def test_machine_readable_names_its_columns(self):
        result, _ = self._invoke('simple')
        self.assertIn(self.HEADER + '\n', result.output)

    def test_machine_readable_expiry_is_the_raw_timestamp(self):
        # A script compares this with the current time, so it is the
        # number the server sent and not a rendered date.
        result, _ = self._invoke('simple')
        self.assertIn('keyname,old,1755300000.0,', result.output)

    def test_an_empty_detail_list_does_not_fall_back(self):
        # A cluster which answered with no keys is not a cluster which
        # could not answer, so the namespace record's names must not
        # reappear underneath.
        result, _ = self._invoke('pretty', detail=[])
        self.assertIn('Keys:', result.output)
        self.assertNotIn('Key Names:', result.output)
        self.assertNotIn('live', result.output)

    def test_machine_readable_falls_back_without_capability(self):
        result, _ = self._invoke('simple', capable=False)
        self.assertIn('keyname,live\n', result.output)

    def test_json_adds_key_details_only_with_capability(self):
        result, _ = self._invoke('json')
        self.assertEqual(self.DETAIL, json.loads(result.output)['key_details'])
        result, _ = self._invoke('json', capable=False)
        self.assertNotIn('key_details', json.loads(result.output))


# Shaped like the server's hold_example: the node and instance of an
# unconsumed hold booked on a node are both empty strings, not nulls.
HOLD = {
    'uuid': 'a-hold',
    'claim_uuid': 'a-claim',
    'namespace': 'testspace',
    'cpus': 4,
    'memory_mb': 8192,
    'disk_gb': 50,
    'node_uuid': 'a-node',
    'displaced_from': '',
    'instance_uuid': '',
    'created_at': 1755213600.0,
    'updated_at': 1755213600.0,
}


class ClaimHoldCommandTestCase(testtools.TestCase):
    """Tests for ``sf-client namespace claim hold``."""

    def _invoke(self, args, output='pretty', incapable=False):
        client = mock.MagicMock()
        client.get_namespace_claim_holds.return_value = [HOLD]
        client.book_namespace_claim_holds.return_value = [HOLD]
        client.release_namespace_claim_hold.return_value = HOLD
        if incapable:
            for verb in ('get_namespace_claim_holds',
                         'book_namespace_claim_holds',
                         'release_namespace_claim_hold'):
                getattr(client, verb).side_effect = apiclient.IncapableException(
                    'no shape holds')

        result = CliRunner().invoke(
            namespace_cmd.namespace, ['claim', 'hold'] + args,
            obj={'CLIENT': client, 'OUTPUT': output},
            catch_exceptions=False)
        return result, client

    def _booked_shapes(self, *specs):
        args = ['book', 'testspace', 'a-claim']
        for spec in specs:
            args += ['--shape', spec]
        result, client = self._invoke(args)
        self.assertEqual(0, result.exit_code, result.output)
        return client.book_namespace_claim_holds.call_args.args[2]

    def test_a_shape_is_coerced_to_the_integers_the_schema_types(self):
        # The values arrive from the command line as strings, and the
        # server's shape schema types every one of these keys as an
        # integer, so a shape sent on uncoerced is a 400.
        shapes = self._booked_shapes('cpus=4,memory=8192,disk=200,count=3')
        self.assertEqual([{'cpus': 4, 'memory': 8192, 'disk': 200,
                           'count': 3}], shapes)
        for value in shapes[0].values():
            self.assertIsInstance(value, int)

    def test_a_shape_may_name_only_some_of_the_keys(self):
        self.assertEqual([{'cpus': 2, 'memory': 1024}],
                         self._booked_shapes('cpus=2,memory=1024'))

    def test_a_repeated_shape_books_a_list_of_shapes(self):
        self.assertEqual(
            [{'cpus': 4, 'memory': 8192}, {'cpus': 1, 'memory': 512}],
            self._booked_shapes('cpus=4,memory=8192', 'cpus=1,memory=512'))

    def test_an_unknown_key_is_refused_and_names_the_ones_that_exist(self):
        # Refused locally rather than forwarded: the server refuses it too,
        # but without saying what could have been written instead.
        result, client = self._invoke(
            ['book', 'testspace', 'a-claim', '--shape', 'cpu=4,memory=8192'])
        self.assertEqual(2, result.exit_code)
        self.assertIn('cpu is not a shape key', result.output)
        self.assertIn('cpus, memory, disk, count', result.output)
        self.assertIn('--shape', result.output)
        client.book_namespace_claim_holds.assert_not_called()

    def test_a_malformed_element_is_refused_rather_than_dropped(self):
        for spec in ('cpus=4,memory', 'cpus', '', 'cpus=4,memory=8192,'):
            result, client = self._invoke(
                ['book', 'testspace', 'a-claim', '--shape', spec])
            self.assertEqual(2, result.exit_code, spec)
            self.assertIn('should be key=value', result.output)
            client.book_namespace_claim_holds.assert_not_called()

    def test_a_value_which_is_not_an_integer_is_refused(self):
        for spec in ('cpus=four,memory=8192', 'cpus=4,memory=8.5',
                     'cpus=4,memory=', 'count=0x3,cpus=1'):
            result, client = self._invoke(
                ['book', 'testspace', 'a-claim', '--shape', spec])
            self.assertEqual(2, result.exit_code, spec)
            self.assertIn('is not an integer', result.output)
            client.book_namespace_claim_holds.assert_not_called()

    def test_booking_nothing_is_a_usage_error(self):
        result, client = self._invoke(['book', 'testspace', 'a-claim'])
        self.assertEqual(2, result.exit_code)
        self.assertIn('Name at least one --shape', result.output)
        client.book_namespace_claim_holds.assert_not_called()

    def test_book_renders_the_holds_it_booked(self):
        result, _ = self._invoke(
            ['book', 'testspace', 'a-claim', '--shape', 'cpus=4,memory=8192'],
            output='simple')
        self.assertEqual(0, result.exit_code, result.output)
        lines = result.output.splitlines()
        self.assertEqual(','.join(namespace_cmd.HOLD_COLUMNS), lines[0])
        self.assertEqual(['a-hold', '4', '8192', '50', 'a-node', '', ''],
                         lines[1].split(','))

    def test_list_asks_the_server_for_the_claim_s_holds(self):
        result, client = self._invoke(
            ['list', 'testspace', 'a-claim'], output='simple')
        self.assertEqual(0, result.exit_code, result.output)
        client.get_namespace_claim_holds.assert_called_once_with(
            'testspace', 'a-claim')
        self.assertIn('a-hold,4,8192,50,a-node,,', result.output)

    def test_list_pretty_names_its_columns(self):
        result, _ = self._invoke(['list', 'testspace', 'a-claim'])
        self.assertEqual(0, result.exit_code, result.output)
        header = result.output.splitlines()[1]
        self.assertEqual(namespace_cmd.HOLD_COLUMNS,
                         [cell.strip() for cell in header.strip('|').split('|')])

    def test_list_json_is_the_payload(self):
        result, _ = self._invoke(['list', 'testspace', 'a-claim'],
                                 output='json')
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual([HOLD], json.loads(result.output))

    def test_a_claim_holding_nothing_lists_a_header_and_no_rows(self):
        # An empty listing is a different answer from a claim which does
        # not exist, so it renders as a listing with no rows rather than
        # as an error.
        client = mock.MagicMock()
        client.get_namespace_claim_holds.return_value = []
        result = CliRunner().invoke(
            namespace_cmd.namespace,
            ['claim', 'hold', 'list', 'testspace', 'a-claim'],
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual([','.join(namespace_cmd.HOLD_COLUMNS)],
                         result.output.splitlines())

    def test_release_names_the_hold_and_shows_what_it_gave_back(self):
        result, client = self._invoke(
            ['release', 'testspace', 'a-claim', 'a-hold'], output='simple')
        self.assertEqual(0, result.exit_code, result.output)
        client.release_namespace_claim_hold.assert_called_once_with(
            'testspace', 'a-claim', 'a-hold')
        self.assertIn('a-hold,4,8192,50,a-node,,', result.output)

    def test_release_json_is_the_payload(self):
        result, _ = self._invoke(
            ['release', 'testspace', 'a-claim', 'a-hold'], output='json')
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual([HOLD], json.loads(result.output))

    def test_an_incapable_server_exits_1_on_every_hold_command(self):
        for args in (['list', 'testspace', 'a-claim'],
                     ['book', 'testspace', 'a-claim', '--shape',
                      'cpus=4,memory=8192'],
                     ['release', 'testspace', 'a-claim', 'a-hold']):
            result, _ = self._invoke(args, incapable=True)
            self.assertEqual(1, result.exit_code, args)
            self.assertEqual('no shape holds\n', result.output)

    def test_the_claim_listing_still_lists_claims(self):
        # The hold listing and the claim listing are both spelled "list",
        # which is why holds are a sub-group: registered on the claim
        # group directly, one would have replaced the other.
        client = mock.MagicMock()
        client.get_namespace_claims.return_value = [CLAIM]
        result = CliRunner().invoke(
            namespace_cmd.namespace, ['claim', 'list', 'testspace'],
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        self.assertEqual(0, result.exit_code, result.output)
        client.get_namespace_claims.assert_called_once_with('testspace')
        self.assertEqual(','.join(namespace_cmd.CLAIM_COLUMNS),
                         result.output.splitlines()[0])

    def test_claim_create_and_update_take_no_shape(self):
        # Shapes are booked against a claim which exists, not folded into
        # its create: booking is a transaction of its own, and a command
        # making two API calls has nothing to repair a half-done one with.
        for command in ('create', 'update'):
            params = namespace_cmd.claim.commands[command].params
            self.assertEqual(
                [], [p.name for p in params if p.name == 'shape'], command)

    def test_the_stale_audit_event_sentence_is_gone(self):
        # The server refuses a placement which would exceed a claim
        # (CLAIM_ENFORCEMENT_HARD), so help which said it was recorded
        # instead told an operator the opposite of what happens.
        help_text = namespace_cmd.claim.commands['create'].help
        self.assertNotIn('audit event rather than refused', help_text)
        self.assertIn('refused', help_text)
