import io
import os
import tempfile
from unittest import mock

import testtools
from click.testing import CliRunner

from shakenfist_client import apiclient
from shakenfist_client import util
from shakenfist_client.commandline import instance as instance_cmd


class ConsoleDataCommandTestCase(testtools.TestCase):
    """Tests for ``sf-client instance consoledata``.

    CliRunner replaces ``sys.stdout`` for output capture, which would
    override any patch we apply to the real ``sys.stdout.isatty``. To
    decouple the tests from the runner's stream, we instead replace the
    ``sys`` *module reference* inside the command module with a fake; the
    production code reaches stdout via that reference, so it sees what we
    want it to see regardless of what the runner does to the real stdout.
    """

    def _fake_sys(self, isatty, buffer):
        fake = mock.MagicMock()
        fake.stdout.isatty.return_value = isatty
        fake.stdout.buffer = buffer
        return fake

    def _invoke(self, mock_client, isatty):
        buffer = io.BytesIO()
        with mock.patch.object(
                instance_cmd, 'sys', self._fake_sys(isatty, buffer)):
            runner = CliRunner()
            result = runner.invoke(
                instance_cmd.instance,
                ['consoledata', 'inst-ref', '100'],
                obj={'CLIENT': mock_client, 'OUTPUT': 'pretty'},
                catch_exceptions=False)
        return result, buffer.getvalue()

    def test_requests_raw_bytes_via_decode_none(self):
        client = mock.Mock()
        client.get_console_data.return_value = b'plain bytes'

        self._invoke(client, isatty=False)

        client.get_console_data.assert_called_once_with(
            'inst-ref', length=100, decode=None)

    def test_non_tty_writes_raw_bytes_unsanitized(self):
        # Bytes containing a CSI colour sequence and a NUL byte must be
        # written byte-for-byte when stdout is a pipe -- preserving
        # fidelity for `sf-client ... consoledata > file`.
        client = mock.Mock()
        raw = b'\x1b[31mred\x1b[0m\x00'
        client.get_console_data.return_value = raw

        result, written = self._invoke(client, isatty=False)

        self.assertEqual(0, result.exit_code)
        self.assertEqual(raw, written)

    def test_tty_strips_escape_and_control_bytes(self):
        client = mock.Mock()
        client.get_console_data.return_value = (
            b'\x1b[31mred\x1b[0m\x00 ok\n')

        result, written = self._invoke(client, isatty=True)

        self.assertEqual(0, result.exit_code)
        # CSI sequences and NUL stripped; printable text and newline kept.
        self.assertEqual(b'red ok\n', written)


def _minimal_instance():
    """The smallest instance dict _show_instance will print in simple
    output mode."""
    return {
        'uuid': 'fake-uuid',
        'name': 'testinst',
        'namespace': 'system',
        'cpus': 1,
        'memory': 1024,
        'disk_spec': [{'type': 'disk', 'bus': None, 'size': 8,
                       'base': 'debian:13'}],
        'video': {'model': 'cirrus', 'memory': 16384, 'vdi': 'spice'},
        'ssh_key': None,
        'user_data': None,
        'side_channels': [],
        'state': 'created',
    }


class CreateSideChannelsTestCase(testtools.TestCase):
    """Tests for the side channel arguments to ``sf-client instance create``.

    The API treats side_channels=None as "apply the server's default set"
    and [] as "explicitly no side channels". click's multiple=True options
    default to an empty tuple, which previously reached the API as [] and
    silently disabled the in-guest agent for every instance created
    without an explicit --side-channel flag.
    """

    def _invoke(self, extra_args):
        client = mock.Mock()
        client.create_instance.return_value = _minimal_instance()
        client.get_instance_metadata.return_value = {}
        client.get_instance_interfaces.return_value = []
        runner = CliRunner()
        result = runner.invoke(
            instance_cmd.instance,
            ['create', 'testinst', '1', '1024', '-d', '8@debian:13'] +
            extra_args,
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        return result, client

    def test_unspecified_side_channels_sends_none(self):
        result, client = self._invoke([])
        self.assertEqual(0, result.exit_code, result.output)
        kwargs = client.create_instance.call_args.kwargs
        self.assertIsNone(kwargs['side_channels'])

    def test_explicit_side_channel_is_passed(self):
        result, client = self._invoke(['-s', 'sf-agent2'])
        self.assertEqual(0, result.exit_code, result.output)
        kwargs = client.create_instance.call_args.kwargs
        self.assertEqual(['sf-agent2'], kwargs['side_channels'])

    def test_multiple_side_channels_are_passed(self):
        result, client = self._invoke(
            ['-s', 'sf-agent', '-s', 'sf-agent2'])
        self.assertEqual(0, result.exit_code, result.output)
        kwargs = client.create_instance.call_args.kwargs
        self.assertEqual(
            ['sf-agent', 'sf-agent2'], kwargs['side_channels'])

    def test_no_side_channels_flag_sends_empty_list(self):
        result, client = self._invoke(['--no-side-channels'])
        self.assertEqual(0, result.exit_code, result.output)
        kwargs = client.create_instance.call_args.kwargs
        self.assertEqual([], kwargs['side_channels'])

    def test_conflicting_side_channel_flags_refused(self):
        result, client = self._invoke(
            ['-s', 'sf-agent2', '--no-side-channels'])
        client.create_instance.assert_not_called()
        self.assertIn('cannot specify both', result.output)
        # Asserted since #505: the refusal printed this and returned, so
        # the command exited 0 and a script saw a successful create.
        self.assertEqual(2, result.exit_code, result.output)


class VdiConsoleCommandTestCase(testtools.TestCase):
    """Tests for ``sf-client instance vdiconsole``.

    The command chooses between the Kerbside proxy path and the direct
    path (from ``check_capability``/``--direct``) and between the ``ryll``
    and ``remote-viewer`` executables (from ``shutil.which``/``--viewer``).
    We mock ``shutil.which``, ``subprocess.run``, ``tempfile.mkstemp`` and
    the client methods so no real viewer is launched and no real file is
    needed.
    """

    def _which(self, present):
        """Return a fake ``shutil.which`` resolving names in ``present``.

        ``present`` maps a viewer name to its absolute path; anything else
        resolves to ``None`` (not on PATH).
        """
        def which(name):
            return present.get(name)
        return which

    def _mkstemp(self):
        """Return a real ``tempfile.mkstemp`` result so the write/unlink in
        the temp-file branches operate on an actual (throwaway) file, while
        recording the name so tests can assert on it."""
        handle, name = self._real_mkstemp()
        self._temp_names.append(name)
        self.addCleanup(
            lambda: os.path.exists(name) and os.unlink(name))
        return handle, name

    def _invoke(self, client, args, which_present, verbose=False):
        self._temp_names = []
        self._real_mkstemp = tempfile.mkstemp
        run = mock.Mock(return_value=mock.Mock(returncode=0))
        mkstemp = mock.Mock(side_effect=self._mkstemp)
        with mock.patch.object(
                instance_cmd.shutil, 'which',
                side_effect=self._which(which_present)) as which, \
            mock.patch.object(
                instance_cmd.subprocess, 'run', run), \
            mock.patch.object(
                instance_cmd.tempfile, 'mkstemp', mkstemp):
            runner = CliRunner()
            result = runner.invoke(
                instance_cmd.instance,
                ['vdiconsole'] + args,
                obj={'CLIENT': client, 'VERBOSE': verbose},
                catch_exceptions=False)
        return result, run, mkstemp, which

    def _client(self, proxy_cap=True, helper_cap=True):
        client = mock.Mock()

        def check_capability(cap):
            if cap == 'vdi-console-proxy':
                return proxy_cap
            if cap == 'vdi-console-helper':
                return helper_cap
            return False
        client.check_capability.side_effect = check_capability
        client.get_vdi_console_proxy.return_value = {
            'url': 'https://kerbside.example/sf-console.vv?token=jwt',
            'expires_at': 1234,
        }
        client.get_vdi_console_proxy_file.return_value = '[proxy vv]'
        client.get_vdi_console_helper.return_value = '[direct vv]'
        return client

    def test_proxy_ryll_uses_url_and_no_tempfile(self):
        # Matrix cell: proxy + ryll. ryll does the token exchange itself,
        # so we pass --url and never mint/fetch or write the .vv.
        client = self._client(proxy_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['inst-ref'], {'ryll': '/usr/bin/ryll'})

        self.assertEqual(0, result.exit_code, result.output)
        run.assert_called_once_with(
            ['/usr/bin/ryll', '--url',
             'https://kerbside.example/sf-console.vv?token=jwt'])
        mkstemp.assert_not_called()
        client.get_vdi_console_proxy.assert_called_once_with('inst-ref')
        client.get_vdi_console_proxy_file.assert_not_called()
        client.get_vdi_console_helper.assert_not_called()

    def test_proxy_remote_viewer_writes_tempfile(self):
        # Matrix cell: proxy + remote-viewer (ryll absent). We fetch the
        # .vv via the proxy-file convenience, write it to a temp file, and
        # launch remote-viewer against the file.
        client = self._client(proxy_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['inst-ref'], {'remote-viewer': '/usr/bin/remote-viewer'})

        self.assertEqual(0, result.exit_code, result.output)
        mkstemp.assert_called_once()
        temp_name = self._temp_names[0]
        run.assert_called_once_with(['/usr/bin/remote-viewer', temp_name])
        client.get_vdi_console_proxy_file.assert_called_once_with('inst-ref')
        client.get_vdi_console_proxy.assert_not_called()
        client.get_vdi_console_helper.assert_not_called()
        # Temp file cleaned up.
        self.assertFalse(os.path.exists(temp_name))

    def test_direct_flag_forces_direct_path(self):
        # Matrix cell: --direct forces the direct-to-hypervisor helper even
        # though the proxy capability is present.
        client = self._client(proxy_cap=True, helper_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['--direct', 'inst-ref'], {'ryll': '/usr/bin/ryll'})

        self.assertEqual(0, result.exit_code, result.output)
        mkstemp.assert_called_once()
        temp_name = self._temp_names[0]
        run.assert_called_once_with(['/usr/bin/ryll', '--file', temp_name])
        client.get_vdi_console_helper.assert_called_once_with('inst-ref')
        client.get_vdi_console_proxy.assert_not_called()
        client.get_vdi_console_proxy_file.assert_not_called()
        self.assertFalse(os.path.exists(temp_name))

    def test_direct_when_server_lacks_proxy_capability(self):
        # Matrix cell: no --direct, but the server does not advertise the
        # proxy, so we fall back to the direct helper path.
        client = self._client(proxy_cap=False, helper_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['inst-ref'], {'ryll': '/usr/bin/ryll'})

        self.assertEqual(0, result.exit_code, result.output)
        mkstemp.assert_called_once()
        temp_name = self._temp_names[0]
        run.assert_called_once_with(['/usr/bin/ryll', '--file', temp_name])
        client.get_vdi_console_helper.assert_called_once_with('inst-ref')
        client.get_vdi_console_proxy.assert_not_called()
        client.get_vdi_console_proxy_file.assert_not_called()

    def test_viewer_override_is_honoured(self):
        # --viewer forces remote-viewer even when ryll is on PATH.
        client = self._client(proxy_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['--viewer', 'remote-viewer', 'inst-ref'],
            {'ryll': '/usr/bin/ryll',
             'remote-viewer': '/usr/bin/remote-viewer'})

        self.assertEqual(0, result.exit_code, result.output)
        temp_name = self._temp_names[0]
        run.assert_called_once_with(['/usr/bin/remote-viewer', temp_name])
        client.get_vdi_console_proxy_file.assert_called_once_with('inst-ref')

    def test_viewer_not_found_exits_nonzero(self):
        # Neither ryll nor remote-viewer resolve on PATH.
        client = self._client(proxy_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['inst-ref'], {})

        self.assertEqual(1, result.exit_code)
        self.assertIn('not found on PATH', result.output)
        run.assert_not_called()
        mkstemp.assert_not_called()

    def test_explicit_viewer_not_found_exits_nonzero(self):
        # An explicit --viewer that does not resolve also errors out.
        client = self._client(proxy_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['--viewer', 'nope', 'inst-ref'],
            {'ryll': '/usr/bin/ryll'})

        self.assertEqual(1, result.exit_code)
        self.assertIn("Viewer 'nope' not found", result.output)
        run.assert_not_called()

    def test_ryll_gets_no_debug_when_verbose(self):
        # Verbose must not add --debug to a ryll launch (not ryll's flag).
        client = self._client(proxy_cap=False, helper_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['inst-ref'], {'ryll': '/usr/bin/ryll'}, verbose=True)

        self.assertEqual(0, result.exit_code, result.output)
        temp_name = self._temp_names[0]
        run.assert_called_once_with(['/usr/bin/ryll', '--file', temp_name])
        self.assertNotIn('--debug', run.call_args.args[0])

    def test_remote_viewer_gets_debug_when_verbose(self):
        # Verbose adds --debug for remote-viewer, before the temp file.
        client = self._client(proxy_cap=False, helper_cap=True)
        result, run, mkstemp, which = self._invoke(
            client, ['inst-ref'],
            {'remote-viewer': '/usr/bin/remote-viewer'}, verbose=True)

        self.assertEqual(0, result.exit_code, result.output)
        temp_name = self._temp_names[0]
        run.assert_called_once_with(
            ['/usr/bin/remote-viewer', '--debug', temp_name])


class VdiConsoleFileCommandTestCase(testtools.TestCase):
    """Tests for ``sf-client instance vdiconsolefile``."""

    def _invoke(self, client, args):
        runner = CliRunner()
        result = runner.invoke(
            instance_cmd.instance,
            ['vdiconsolefile'] + args,
            obj={'CLIENT': client, 'VERBOSE': False},
            catch_exceptions=False)
        return result

    def _client(self, proxy_cap=True, helper_cap=True):
        client = mock.Mock()

        def check_capability(cap):
            if cap == 'vdi-console-proxy':
                return proxy_cap
            if cap == 'vdi-console-helper':
                return helper_cap
            return False
        client.check_capability.side_effect = check_capability
        client.get_vdi_console_proxy_file.return_value = '[proxy vv]'
        client.get_vdi_console_helper.return_value = '[direct vv]'
        return client

    def test_proxy_path_prints_proxy_file(self):
        client = self._client(proxy_cap=True)
        result = self._invoke(client, ['inst-ref'])

        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('[proxy vv]', result.output)
        client.get_vdi_console_proxy_file.assert_called_once_with('inst-ref')
        client.get_vdi_console_helper.assert_not_called()

    def test_direct_flag_prints_helper(self):
        client = self._client(proxy_cap=True, helper_cap=True)
        result = self._invoke(client, ['--direct', 'inst-ref'])

        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('[direct vv]', result.output)
        client.get_vdi_console_helper.assert_called_once_with('inst-ref')
        client.get_vdi_console_proxy_file.assert_not_called()

    def test_no_proxy_capability_prints_helper(self):
        client = self._client(proxy_cap=False, helper_cap=True)
        result = self._invoke(client, ['inst-ref'])

        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('[direct vv]', result.output)
        client.get_vdi_console_helper.assert_called_once_with('inst-ref')
        client.get_vdi_console_proxy_file.assert_not_called()

    def test_no_capabilities_exits_nonzero(self):
        client = self._client(proxy_cap=False, helper_cap=False)
        result = self._invoke(client, ['inst-ref'])

        self.assertEqual(1, result.exit_code)
        self.assertIn('does not implement VDI console helpers', result.output)


class ExecuteDeadlineOptionTestCase(testtools.TestCase):
    """Tests for ``--deadline`` on ``sf-client instance execute``."""

    def _invoke(self, extra_args, capable=True):
        client = mock.Mock()
        client.check_capability.return_value = capable
        client.instance_execute.return_value = {'results': {'0': {
            'return-code': 0, 'stdout': '', 'stderr': ''}}}
        runner = CliRunner()
        result = runner.invoke(
            instance_cmd.instance,
            ['execute', 'inst-ref', 'true'] + extra_args,
            obj={'CLIENT': client, 'OUTPUT': 'pretty'},
            catch_exceptions=False)
        return result, client

    def test_unspecified_deadline_sends_none(self):
        result, client = self._invoke([])
        self.assertEqual(0, result.exit_code, result.output)
        client.instance_execute.assert_called_once_with(
            'inst-ref', 'true', deadline_seconds=None)

    def test_explicit_deadline_is_passed(self):
        result, client = self._invoke(['--deadline', '30'])
        self.assertEqual(0, result.exit_code, result.output)
        client.instance_execute.assert_called_once_with(
            'inst-ref', 'true', deadline_seconds=30)

    def test_zero_deadline_is_passed_not_dropped(self):
        # 0 means "no wall clock deadline at all" to the server, so it must
        # survive the client's `is not None` tests all the way to the wire.
        result, client = self._invoke(['--deadline', '0'])
        self.assertEqual(0, result.exit_code, result.output)
        client.instance_execute.assert_called_once_with(
            'inst-ref', 'true', deadline_seconds=0)

    def test_explicit_deadline_warns_when_server_is_incapable(self):
        # An omitted flag means "whatever the server does by default", which
        # is exactly what an old server gives, so silence is right there. A
        # value the user typed is a request, and dropping it silently hands
        # them a budget they did not ask for with no clue why.
        result, _ = self._invoke(['--deadline', '30'], capable=False)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('does not support --deadline', result.output)

    def test_omitted_deadline_does_not_warn_when_server_is_incapable(self):
        result, _ = self._invoke([], capable=False)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertNotIn('does not support', result.output)

    def test_no_progress_timeout_option(self):
        result = CliRunner().invoke(
            instance_cmd.instance, ['execute', '--help'],
            obj={'CLIENT': mock.Mock(), 'OUTPUT': 'pretty'})
        self.assertEqual(0, result.exit_code, result.output)
        self.assertNotIn('--progress-timeout', result.output)


class UploadDeadlineOptionsTestCase(testtools.TestCase):
    """Tests for ``--deadline`` and ``--progress-timeout`` on
    ``sf-client instance upload``.
    """

    def _invoke(self, extra_args, capable=True, recycle=False):
        """Drive ``instance upload`` against a client with known capabilities.

        ``check_capability`` is answered per capability rather than with one
        blanket value, because the two this command consults are
        independent: ``blob-search-by-hash`` decides whether the checksum
        shortcut runs, and ``agentoperation-deadlines`` decides whether the
        timing flags reach the wire. A single ``return_value`` ties them
        together and leaves half of that matrix untested.
        """
        capabilities = {'blob-search-by-hash': recycle,
                        'agentoperation-deadlines': capable}
        client = mock.Mock()
        client.check_capability.side_effect = lambda name: capabilities[name]
        client.blob_artifact.return_value = {
            'uuid': 'art-uuid', 'blob_uuid': 'blob-uuid'}
        runner = CliRunner()
        with tempfile.NamedTemporaryFile() as source:
            with mock.patch.object(
                    util, 'upload_artifact_with_progress',
                    return_value={'uuid': 'art-uuid', 'blob_uuid': 'blob-uuid'}), \
                    mock.patch.object(
                        util, 'checksum_with_progress',
                        return_value={'uuid': 'blob-uuid'}):
                result = runner.invoke(
                    instance_cmd.instance,
                    ['upload', 'inst-ref', source.name, '/dest'] + extra_args,
                    obj={'CLIENT': client, 'OUTPUT': 'pretty'},
                    catch_exceptions=False)
        return result, client

    def test_unspecified_options_send_none(self):
        result, client = self._invoke([])
        self.assertEqual(0, result.exit_code, result.output)
        kwargs = client.instance_put_blob.call_args.kwargs
        self.assertIsNone(kwargs['deadline_seconds'])
        self.assertIsNone(kwargs['progress_timeout_seconds'])

    def test_explicit_options_are_passed(self):
        result, client = self._invoke(
            ['--deadline', '30', '--progress-timeout', '10'])
        self.assertEqual(0, result.exit_code, result.output)
        kwargs = client.instance_put_blob.call_args.kwargs
        self.assertEqual(30, kwargs['deadline_seconds'])
        self.assertEqual(10, kwargs['progress_timeout_seconds'])
        self.assertNotIn('does not support', result.output)

    def test_explicit_options_are_passed_when_recycling_a_blob(self):
        # The other branch of the upload: a blob with this checksum already
        # exists in the cluster, so nothing is transferred. The flags have
        # to reach the agent operation just the same, because the agent
        # operation is the part they bound.
        result, client = self._invoke(
            ['--deadline', '30', '--progress-timeout', '10'], recycle=True)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('Recycling existing blob', result.output)
        kwargs = client.instance_put_blob.call_args.kwargs
        self.assertEqual(30, kwargs['deadline_seconds'])
        self.assertEqual(10, kwargs['progress_timeout_seconds'])

    def test_explicit_options_warn_when_server_is_incapable(self):
        result, _ = self._invoke(
            ['--deadline', '30', '--progress-timeout', '10'], capable=False)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('--deadline, --progress-timeout', result.output)

    def test_omitted_options_do_not_warn_when_server_is_incapable(self):
        result, _ = self._invoke([], capable=False)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertNotIn('does not support', result.output)

    def test_the_warning_precedes_the_upload(self):
        # The capability check needs nothing the upload produces, so
        # emitting the warning afterwards tells a user their --deadline
        # cannot be honoured only once a multi-gigabyte file has finished
        # crossing the network -- long past the point where they could
        # have done anything about it.
        calls = []
        client = mock.Mock()
        client.check_capability.side_effect = lambda name: False
        real_warn = instance_cmd._warn_if_timing_unsupported

        def warn(ctx, timings):
            calls.append('warn')
            return real_warn(ctx, timings)

        def upload(*args, **kwargs):
            calls.append('upload')
            return {'uuid': 'art-uuid', 'blob_uuid': 'blob-uuid'}

        with tempfile.NamedTemporaryFile() as source, \
                mock.patch.object(
                    instance_cmd, '_warn_if_timing_unsupported', warn), \
                mock.patch.object(util, 'upload_artifact_with_progress', upload):
            result = CliRunner().invoke(
                instance_cmd.instance,
                ['upload', 'inst-ref', source.name, '/dest', '--deadline', '30'],
                obj={'CLIENT': client, 'OUTPUT': 'pretty'},
                catch_exceptions=False)

        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual(['warn', 'upload'], calls)
        self.assertIn('does not support --deadline', result.output)


class DownloadDeadlineOptionsTestCase(testtools.TestCase):
    """Tests for ``--deadline`` and ``--progress-timeout`` on
    ``sf-client instance download``.
    """

    def _invoke(self, extra_args):
        client = mock.Mock()
        client.instance_get.return_value = {
            'results': {'0': {'content_blob': 'blob-uuid'}}}
        client.get_blob_data.return_value = [b'data']
        runner = CliRunner()
        with tempfile.TemporaryDirectory() as tmpdir:
            destination = os.path.join(tmpdir, 'dest')
            result = runner.invoke(
                instance_cmd.instance,
                ['download', 'inst-ref', '/source', destination] + extra_args,
                obj={'CLIENT': client, 'OUTPUT': 'pretty'},
                catch_exceptions=False)
        return result, client

    def test_unspecified_options_send_none(self):
        result, client = self._invoke([])
        self.assertEqual(0, result.exit_code, result.output)
        client.instance_get.assert_called_once_with(
            'inst-ref', '/source', deadline_seconds=None,
            progress_timeout_seconds=None)

    def test_explicit_options_are_passed(self):
        result, client = self._invoke(
            ['--deadline', '30', '--progress-timeout', '10'])
        self.assertEqual(0, result.exit_code, result.output)
        client.instance_get.assert_called_once_with(
            'inst-ref', '/source', deadline_seconds=30,
            progress_timeout_seconds=10)

    def test_zero_options_are_passed_not_dropped(self):
        result, client = self._invoke(
            ['--deadline', '0', '--progress-timeout', '0'])
        self.assertEqual(0, result.exit_code, result.output)
        client.instance_get.assert_called_once_with(
            'inst-ref', '/source', deadline_seconds=0,
            progress_timeout_seconds=0)

    def test_explicit_options_warn_when_server_is_incapable(self):
        client = mock.Mock()
        client.check_capability.return_value = False
        client.instance_get.return_value = {
            'results': {'0': {'content_blob': 'blob-uuid'}}}
        client.get_blob_data.return_value = [b'data']
        with tempfile.TemporaryDirectory() as tmpdir:
            result = CliRunner().invoke(
                instance_cmd.instance,
                ['download', 'inst-ref', '/source',
                 os.path.join(tmpdir, 'dest'),
                 '--deadline', '30', '--progress-timeout', '10'],
                obj={'CLIENT': client, 'OUTPUT': 'pretty'},
                catch_exceptions=False)

        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('--deadline, --progress-timeout', result.output)


class UploadModeTestCase(testtools.TestCase):
    """The mode ``sf-client instance upload`` sends for the uploaded file.

    The server declares ``mode`` as a string, so the ``st_mode`` integer
    this command used to send is refused by schema enforcement before the
    handler runs ("Malformed Request: mode: Not a valid string", issue
    #428). Both readers of a numeric mode parse it with ``int()``, base
    ten, so the string has to be the decimal spelling: the octal one a
    human would write is read as a different mode entirely.
    """

    def _invoke(self, file_mode):
        client = mock.Mock()
        client.check_capability.side_effect = lambda name: {
            'blob-search-by-hash': False,
            'agentoperation-deadlines': True}[name]
        runner = CliRunner()
        with tempfile.NamedTemporaryFile() as source:
            os.chmod(source.name, file_mode)
            with mock.patch.object(
                    util, 'upload_artifact_with_progress',
                    return_value={'uuid': 'art-uuid', 'blob_uuid': 'blob-uuid'}):
                result = runner.invoke(
                    instance_cmd.instance,
                    ['upload', 'inst-ref', source.name, '/dest'],
                    obj={'CLIENT': client, 'OUTPUT': 'pretty'},
                    catch_exceptions=False)
        return result, client.instance_put_blob.call_args.args[3]

    def test_mode_is_a_string(self):
        result, mode = self._invoke(0o644)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertIsInstance(mode, str)

    def test_mode_is_the_decimal_spelling_of_the_permission_bits(self):
        # 0o644 is 420 in decimal, and 420 is what int(mode) must yield
        # on the other side. '644' would be read as 644, which is 0o1204.
        for file_mode, expected in ((0o644, '420'), (0o755, '493'),
                                    (0o600, '384')):
            result, mode = self._invoke(file_mode)
            self.assertEqual(0, result.exit_code, result.output)
            self.assertEqual(expected, mode)

    def test_the_file_type_bits_are_not_sent(self):
        # st_mode for a regular file is 0o100644, and chmod() only
        # ignored the 0o100000 because the kernel does.
        result, mode = self._invoke(0o644)
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual(0o644, int(mode))
        self.assertNotEqual(str(0o100644), mode)

    def test_the_command_help_explains_the_decimal_spelling(self):
        # AGENTS.md names this help as the user-facing home for the
        # invariant, so it has to actually say it: the spelling is
        # visible to anyone who looks at the agent operation, and
        # nothing else a user can reach explains it.
        result = CliRunner().invoke(
            instance_cmd.instance, ['upload', '--help'])
        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('decimal', result.output)
        self.assertIn('420', result.output)


class NetspecFloatTestCase(testtools.TestCase):
    """The float key in a long form networkspec.

    ``float`` was read with ``s[1] in ['true', 'True']``, so every other
    spelling the API accepts -- ``yes``, ``on``, ``1``, ``t``, ``y``,
    ``TRUE`` -- meant false, silently, and the instance came up without a
    floating IP (issue #401). The parser is shared by ``instance create``
    and ``instance add-interface``; these drive it through
    ``add-interface``, which is the one that does nothing else.
    """

    def _invoke(self, spec):
        client = mock.Mock()
        runner = CliRunner()
        result = runner.invoke(
            instance_cmd.instance,
            ['add-interface', 'inst-ref', '-N', spec],
            obj={'CLIENT': client, 'OUTPUT': 'pretty'},
            catch_exceptions=False)
        return result, client

    def _float(self, spelling):
        result, client = self._invoke(
            'network_uuid=netuuid,float=%s' % spelling)
        self.assertEqual(0, result.exit_code, result.output)
        return client.add_instance_interface.call_args.args[1]['float']

    def test_every_true_spelling_the_api_accepts(self):
        for spelling in ('true', 'True', 'TRUE', 't', 'T', 'yes', 'Yes',
                         'YES', 'y', 'Y', 'on', 'On', 'ON', '1'):
            self.assertIs(
                True, self._float(spelling),
                f'float={spelling} did not mean true')

    def test_every_false_spelling_the_api_accepts(self):
        for spelling in ('false', 'False', 'FALSE', 'f', 'F', 'no', 'No',
                         'NO', 'n', 'N', 'off', 'Off', 'OFF', '0'):
            self.assertIs(
                False, self._float(spelling),
                f'float={spelling} did not mean false')

    def test_a_spelling_the_api_does_not_accept_is_refused(self):
        # Not sent on with a guess: the server reads an unknown spelling
        # with bool(), which makes every non-empty string true, so a typo
        # would become a floating IP nobody asked for.
        for spelling in ('maybe', 'tRuE', 'yesplease', ''):
            result, client = self._invoke(
                'network_uuid=netuuid,float=%s' % spelling)
            self.assertEqual(2, result.exit_code, result.output)
            self.assertIn('is not a boolean', result.output)
            client.add_instance_interface.assert_not_called()

    def test_other_keys_are_still_passed_through_as_strings(self):
        result, client = self._invoke(
            'network_uuid=netuuid,macaddress=00:11:22:33:44:55,float=yes')
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual(
            {'network_uuid': 'netuuid', 'macaddress': '00:11:22:33:44:55',
             'float': True},
            client.add_instance_interface.call_args.args[1])

    def _create(self, *specs):
        # instance create is the other caller of the shared parser, and
        # it is the route issue #401 was reported through: it builds a
        # list of netdefs rather than one netdesc, so the value has
        # further to travel. Takes several specs because a malformed one
        # after a well formed one is its own case.
        client = mock.Mock()
        client.create_instance.return_value = _minimal_instance()
        client.get_instance_metadata.return_value = {}
        client.get_instance_interfaces.return_value = []
        args = ['create', 'testinst', '1', '1024', '-d', '8@debian:13']
        for spec in specs:
            args.extend(['-N', spec])
        runner = CliRunner()
        result = runner.invoke(
            instance_cmd.instance, args,
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        return result, client

    def test_instance_create_sends_the_boolean_it_read(self):
        result, client = self._create('network_uuid=netuuid,float=yes')
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual(
            [{'network_uuid': 'netuuid', 'float': True}],
            client.create_instance.call_args.args[3])

    def test_instance_create_refuses_a_spelling_the_api_does_not_accept(self):
        result, client = self._create('network_uuid=netuuid,float=maybe')
        self.assertEqual(2, result.exit_code, result.output)
        self.assertIn('is not a boolean', result.output)
        client.create_instance.assert_not_called()

    def test_add_interface_refuses_malformed_elements(self):
        for spec in ('network_uuid=netuuid,float',
                     'network_uuid=netuuid,float=yes=no',
                     'network_uuid=netuuid,'):
            result, client = self._invoke(spec)
            self.assertEqual(2, result.exit_code, result.output)
            self.assertIn('--networkspec', result.output)
            self.assertIn('key=value', result.output)
            client.add_instance_interface.assert_not_called()

    def test_create_refuses_malformed_elements(self):
        for spec in ('network_uuid=netuuid,float',
                     'network_uuid=netuuid,float=yes=no',
                     'network_uuid=netuuid,'):
            result, client = self._create(spec)
            self.assertEqual(2, result.exit_code, result.output)
            self.assertIn('--networkspec', result.output)
            self.assertIn('key=value', result.output)
            client.create_instance.assert_not_called()

    def test_create_refuses_malformed_network_after_valid_network(self):
        result, client = self._create('network_uuid=valid,float=yes',
                                      'network_uuid=netuuid,float')
        self.assertEqual(2, result.exit_code, result.output)
        self.assertIn('--networkspec', result.output)
        self.assertIn('key=value', result.output)
        client.create_instance.assert_not_called()

    def test_both_networkspec_options_offer_one_set_of_spellings(self):
        # The help is written once, from util.API_BOOLEAN_HELP, because a
        # second wording of the server's set is a second thing to correct
        # when that set changes -- which is the drift the shared reader
        # exists to prevent.
        helps = []
        for command in ('create', 'add-interface'):
            params = instance_cmd.instance.commands[command].params
            option = [p for p in params if p.name == 'networkspec'][0]
            helps.append(option.help)

        self.assertEqual(helps[0], helps[1])
        for text in helps:
            self.assertIn(util.API_BOOLEAN_HELP, text)

    def test_the_refusal_names_the_option(self):
        # Raised without param_hint the message reads "Invalid value:",
        # which tells someone who passed several -N flags nothing about
        # which input was refused.
        result, _ = self._invoke('network_uuid=netuuid,float=maybe')
        self.assertIn('--networkspec', result.output)


class CreateRefusalExitCodeTestCase(testtools.TestCase):
    """Every refusal ``instance create`` makes has to exit non-zero.

    Eight of them printed a complaint and returned, which exits 0, so a
    script saw a successful create where nothing had been created. The
    networkspec element refusal was converted in #502 and the rest in
    #505; the cost of the split was that one command refused ``-N`` with
    exit 2 and ``-D`` with exit 0.

    Each case asserts the exit code, that the API was never called, and
    that the message names the input refused -- the last because a create
    carries several of these options and "Invalid value:" alone does not
    say which one was wrong.
    """

    def _create(self, extra_args):
        client = mock.Mock()
        client.create_instance.return_value = _minimal_instance()
        client.get_instance_metadata.return_value = {}
        client.get_instance_interfaces.return_value = []
        result = CliRunner().invoke(
            instance_cmd.instance,
            ['create', 'testinst', '1', '1024'] + extra_args,
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        return result, client

    def _refused(self, extra_args, hint):
        result, client = self._create(extra_args)
        self.assertEqual(2, result.exit_code, result.output)
        self.assertIn(hint, result.output)
        client.create_instance.assert_not_called()
        return result.output

    DISK = ['-d', '8@debian:13']

    def test_memory_below_the_floor_without_force(self):
        client = mock.Mock()
        client.create_instance.return_value = _minimal_instance()
        result = CliRunner().invoke(
            instance_cmd.instance,
            ['create', 'testinst', '1', '64'] + self.DISK,
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        self.assertEqual(2, result.exit_code, result.output)
        self.assertIn('MEMORY', result.output)
        self.assertIn('--force', result.output)
        client.create_instance.assert_not_called()

    def test_force_still_allows_a_small_instance(self):
        # The refusal is the flag's whole purpose, so prove --force still
        # gets past it rather than only that the refusal fires.
        client = mock.Mock()
        client.create_instance.return_value = _minimal_instance()
        client.get_instance_metadata.return_value = {}
        client.get_instance_interfaces.return_value = []
        result = CliRunner().invoke(
            instance_cmd.instance,
            ['create', 'testinst', '1', '64', '--force'] + self.DISK,
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        self.assertEqual(0, result.exit_code, result.output)
        client.create_instance.assert_called_once()

    def test_no_disk_at_all(self):
        output = self._refused([], 'at least one disk')
        self.assertIn('--diskspec', output)

    def test_short_form_disk_size_is_not_an_integer(self):
        self._refused(['-d', 'notanint@debian:13'], '--disk')

    def test_diskspec_element_is_not_key_value(self):
        self._refused(self.DISK + ['-D', 'size'], '--diskspec')

    def test_diskspec_has_an_empty_element(self):
        output = self._refused(self.DISK + ['-D', 'size=8,'], '--diskspec')
        self.assertIn('empty element', output)

    def test_videospec_element_is_not_key_value(self):
        output = self._refused(self.DISK + ['-V', 'model'], '--videospec')
        # The message was built from two concatenated string literals and
        # rendered with a double space between the dash and "should".
        self.assertNotIn('  ', output.split('Error:')[-1])

    def test_metadata_is_not_key_value(self):
        self._refused(self.DISK + ['-m', 'noequals'], '--metadata')

    def test_metadata_reserved_key_without_valid_json(self):
        output = self._refused(self.DISK + ['-m', 'tags={oops'], '--metadata')
        self.assertIn('valid JSON', output)

    def test_metadata_plain_key_is_not_parsed_as_json(self):
        # Only tags and affinity are parsed, so a plain key carrying
        # something JSON-shaped is a string and the create goes ahead.
        result, client = self._create(self.DISK + ['-m', 'k={oops'])
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual({'k': '{oops'},
                         client.create_instance.call_args.kwargs['metadata'])


class SetMetadataRefusalExitCodeTestCase(testtools.TestCase):
    """``instance set-metadata`` refused invalid JSON with exit 0 too.

    The same defect as the create cases, in a different command, found
    while fixing them: it is the second caller of ``_convert_metadata``,
    which printed its own complaint and re-raised, so both callers caught
    the exception and returned without an exit code.
    """

    def _set(self, key, value):
        client = mock.Mock()
        result = CliRunner().invoke(
            instance_cmd.instance,
            ['set-metadata', 'inst-ref', key, value],
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        return result, client

    def test_reserved_key_without_valid_json(self):
        result, client = self._set('tags', '{oops')
        self.assertEqual(2, result.exit_code, result.output)
        self.assertIn('VALUE', result.output)
        self.assertIn('valid JSON', result.output)
        client.set_instance_metadata_item.assert_not_called()

    def test_reserved_key_with_valid_json_is_parsed(self):
        result, client = self._set('tags', '["batch"]')
        self.assertEqual(0, result.exit_code, result.output)
        client.set_instance_metadata_item.assert_called_once_with(
            'inst-ref', 'tags', ['batch'])

    def test_a_plain_key_is_passed_through_as_a_string(self):
        result, client = self._set('owner', 'mikal')
        self.assertEqual(0, result.exit_code, result.output)
        client.set_instance_metadata_item.assert_called_once_with(
            'inst-ref', 'owner', 'mikal')


class FloatedOptionHelpTestCase(testtools.TestCase):
    """``--floated`` takes the short form, and its help has to say so.

    The help read "As for --networkspec, but with implied float of the
    interface." for as long as the option has existed, but ``--floated``
    is parsed by ``_parse_spec()`` -- the ``network@address`` short form
    ``--network`` takes -- and never reaches
    ``_parse_detailed_netspec()``. The cross-reference was harmless while
    the networkspec help said nothing about syntax; once it described
    comma-separated key=value elements, a reader following it would write
    ``-f network_uuid=net,float=yes`` and get a 404 on a network of that
    name (issue #504).
    """

    def _floated(self, value):
        client = mock.Mock()
        result = CliRunner().invoke(
            instance_cmd.instance,
            ['add-interface', 'inst-ref', '-f', value],
            obj={'CLIENT': client, 'OUTPUT': 'pretty'},
            catch_exceptions=False)
        self.assertEqual(0, result.exit_code, result.output)
        return client.add_instance_interface.call_args.args[1]

    def test_the_help_names_the_option_floated_actually_follows(self):
        for command in ('create', 'add-interface'):
            params = instance_cmd.instance.commands[command].params
            option = [p for p in params if p.name == 'floated'][0]
            self.assertIn('--network,', option.help)
            self.assertNotIn('--networkspec', option.help)

    def test_floated_reads_the_short_form(self):
        self.assertEqual(
            {'network_uuid': 'netname', 'macaddress': None,
             'model': 'virtio', 'float': True, 'address': '10.0.0.4'},
            self._floated('netname@10.0.0.4'))

    def test_floated_does_not_read_a_networkspec(self):
        # The whole string becomes the network reference, which is what
        # makes following the old cross-reference a 404 rather than an
        # error the client can explain.
        self.assertEqual(
            'network_uuid=net,float=yes',
            self._floated('network_uuid=net,float=yes')['network_uuid'])


class AwaitCommandTestCase(testtools.TestCase):
    """``sf-client instance await`` must call a method the client has.

    client-python#427: the command called ``instance_await_agent_ready``,
    which ``apiclient.Client`` has never defined, so every invocation
    ended in an AttributeError. Nothing caught it because there was no
    test, and because the other command tests here pass a bare
    ``mock.Mock()`` as the client -- which answers to any attribute name
    at all, including a misspelt one. These use an autospec of the real
    class instead, so a renamed or deleted method fails a test rather
    than the command.
    """

    def _client(self):
        return mock.create_autospec(apiclient.Client, instance=True)

    def _invoke(self, client):
        runner = CliRunner()
        return runner.invoke(
            instance_cmd.instance, ['await', 'inst-ref'],
            obj={'CLIENT': client, 'OUTPUT': 'pretty'},
            catch_exceptions=False)

    def test_await_calls_await_agent_ready(self):
        client = self._client()

        result = self._invoke(client)

        self.assertEqual(0, result.exit_code, result.output)
        client.await_agent_ready.assert_called_once_with('inst-ref')

    def test_await_reports_an_instance_which_will_never_be_ready(self):
        # The command's own error path, which an AttributeError raised
        # before it could never reach.
        client = self._client()
        client.await_agent_ready.side_effect = \
            apiclient.InstanceWillNeverBeReady('instance deleted')

        result = self._invoke(client)

        self.assertEqual(1, result.exit_code, result.output)
        self.assertIn('Instance will never be ready', result.output)
        self.assertIn('instance deleted', result.output)


class CreateHoldOptionTestCase(testtools.TestCase):
    """The --hold option on ``sf-client instance create``.

    A hold is a booking the cluster already made and chose a node for,
    which this instance consumes. It is a different thing from
    --placement, which names a node and overrides the scheduler, and the
    two are kept apart in the help as well as in the body.
    """

    def _invoke(self, extra_args, incapable=False):
        client = mock.Mock()
        client.create_instance.return_value = _minimal_instance()
        client.get_instance_metadata.return_value = {}
        client.get_instance_interfaces.return_value = []
        if incapable:
            client.create_instance.side_effect = apiclient.IncapableException(
                'no shape holds')
        result = CliRunner().invoke(
            instance_cmd.instance,
            ['create', 'testinst', '1', '1024', '-d', '8@debian:13'] +
            extra_args,
            obj={'CLIENT': client, 'OUTPUT': 'simple'},
            catch_exceptions=False)
        return result, client

    def test_a_named_hold_reaches_create_instance(self):
        result, client = self._invoke(['--hold', 'a-hold'])
        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual('a-hold', client.create_instance.call_args.kwargs['hold'])

    def test_no_hold_sends_none(self):
        # Not an empty string: naming no hold does not mean no hold is
        # used, it means the server picks whichever of the namespace's
        # bookings fits, and the client sends nothing at all.
        result, client = self._invoke([])
        self.assertEqual(0, result.exit_code, result.output)
        self.assertIsNone(client.create_instance.call_args.kwargs['hold'])

    def test_a_hold_and_a_forced_node_are_separate_arguments(self):
        result, client = self._invoke(
            ['--hold', 'a-hold', '--placement', 'a-node'])
        self.assertEqual(0, result.exit_code, result.output)
        kwargs = client.create_instance.call_args.kwargs
        self.assertEqual('a-hold', kwargs['hold'])
        self.assertEqual('a-node', kwargs['force_placement'])

    def test_each_option_help_says_which_it_is(self):
        params = instance_cmd.instance.commands['create'].params
        helps = {p.name: p.help for p in params
                 if p.name in ('hold', 'placement')}
        self.assertIn('node', helps['placement'])
        self.assertIn('capacity hold', helps['hold'])
        self.assertIn('not --placement', helps['hold'])

    def test_an_incapable_server_exits_1_rather_than_tracebacks(self):
        result, _ = self._invoke(['--hold', 'a-hold'], incapable=True)
        self.assertEqual(1, result.exit_code)
        self.assertIn('no shape holds', result.output)
