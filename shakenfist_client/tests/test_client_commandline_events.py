from unittest import mock

import testtools
from click.testing import CliRunner

from shakenfist_client.commandline import artifact as artifact_cmd
from shakenfist_client.commandline import blob as blob_cmd
from shakenfist_client.commandline import instance as instance_cmd
from shakenfist_client.commandline import namespace as namespace_cmd
from shakenfist_client.commandline import network as network_cmd
from shakenfist_client.commandline import node as node_cmd

# Every "* events" command, with the client method it calls. The table is
# the point of this file: --limit is declared seven times and the type was
# missing from all seven, so a test which covers one command does not
# protect the others.
EVENTS_COMMANDS = [
    ('artifact events', artifact_cmd.artifact,
     ['events', 'art-ref'], 'get_artifact_events'),
    ('blob events', blob_cmd.blob,
     ['events', 'blob-uuid'], 'get_blob_events'),
    ('instance events', instance_cmd.instance,
     ['events', 'inst-ref'], 'get_instance_events'),
    ('namespace events', namespace_cmd.namespace,
     ['events', 'testspace'], 'get_namespace_events'),
    ('namespace claim events', namespace_cmd.namespace,
     ['claim', 'events', 'testspace', 'a-claim'], 'get_namespace_claim_events'),
    ('network events', network_cmd.network,
     ['events', 'net-ref'], 'get_network_events'),
    ('node events', node_cmd.node,
     ['events', 'sf-1'], 'get_node_events'),
]


class EventsLimitTypeTestCase(testtools.TestCase):
    """--limit must reach the API as an int, on every events command.

    An untyped click option hands the command a string, and the client
    sends it unchanged. The server's events endpoints compare the limit
    against an int, so a released server answers "Malformed Request:
    '<=' not supported between instances of 'str' and 'int'" and returns
    nothing (issue #370). Current servers coerce the value before the
    comparison, which hides the defect rather than removing it: the
    client is still sending a string where the published specification
    declares an integer.
    """

    def _invoke(self, group, args, method, output='json'):
        client = mock.MagicMock()
        getattr(client, method).return_value = []

        runner = CliRunner()
        result = runner.invoke(
            group, args,
            obj={'CLIENT': client, 'OUTPUT': output},
            catch_exceptions=False)
        return result, client

    def test_limit_is_sent_as_an_int(self):
        for name, group, args, method in EVENTS_COMMANDS:
            result, client = self._invoke(group, args + ['-l', '4000'], method)

            self.assertEqual(0, result.exit_code, f'{name}: {result.output}')
            kwargs = getattr(client, method).call_args.kwargs
            self.assertEqual(
                4000, kwargs['limit'],
                f'{name} sent {kwargs["limit"]!r} as its limit')
            self.assertIsInstance(
                kwargs['limit'], int,
                f'{name} sent {type(kwargs["limit"]).__name__}, not int')

    def test_an_omitted_limit_is_still_none(self):
        for name, group, args, method in EVENTS_COMMANDS:
            result, client = self._invoke(group, args, method)

            self.assertEqual(0, result.exit_code, f'{name}: {result.output}')
            kwargs = getattr(client, method).call_args.kwargs
            self.assertIsNone(kwargs['limit'], f'{name} invented a limit')

    def test_a_non_numeric_limit_is_refused_at_the_cli(self):
        # The other half of typing the option: a value which cannot be a
        # limit is now refused before a request is made, rather than
        # travelling to the cluster to be refused there.
        for name, group, args, method in EVENTS_COMMANDS:
            result, client = self._invoke(group, args + ['-l', 'lots'], method)

            self.assertEqual(2, result.exit_code, f'{name}: {result.output}')
            getattr(client, method).assert_not_called()

    def test_a_limit_of_zero_is_refused_at_the_cli(self):
        # The value typing the option changed the meaning of. An untyped
        # option handed the client the string '0', which is truthy, so it
        # travelled to the cluster; the int 0 is falsy, and the client
        # dropped it from the body, turning "the fewest events you can
        # give me" into an unlimited query with nothing said. The
        # published schema puts a floor of 1 under the limit, so the
        # option is declared with that floor and the CLI refuses a zero
        # before a request is made.
        for name, group, args, method in EVENTS_COMMANDS:
            result, client = self._invoke(group, args + ['-l', '0'], method)

            self.assertEqual(2, result.exit_code, f'{name}: {result.output}')
            getattr(client, method).assert_not_called()

    def test_a_negative_limit_is_refused_at_the_cli(self):
        for name, group, args, method in EVENTS_COMMANDS:
            result, client = self._invoke(group, args + ['-l', '-5'], method)

            self.assertEqual(2, result.exit_code, f'{name}: {result.output}')
            getattr(client, method).assert_not_called()

    def test_the_servers_ceiling_is_not_mirrored_at_the_cli(self):
        # The schema publishes a maximum of 1000 as well as a minimum of
        # 1, and only the minimum is declared here: a ceiling is server
        # side policy which a newer server may raise, and a client which
        # refuses a limit the cluster would have accepted is the worse
        # failure. The floor is arithmetic and cannot move.
        for name, group, args, method in EVENTS_COMMANDS:
            result, client = self._invoke(group, args + ['-l', '5000'], method)

            self.assertEqual(0, result.exit_code, f'{name}: {result.output}')
            self.assertEqual(
                5000, getattr(client, method).call_args.kwargs['limit'],
                f'{name} did not pass a limit above the server ceiling on')
