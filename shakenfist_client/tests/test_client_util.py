import io
import os
import tempfile
from unittest import mock

import testtools

from shakenfist_client import apiclient
from shakenfist_client import util


class SanitizeTerminalBytesTestCase(testtools.TestCase):
    def test_plain_text_is_unchanged(self):
        self.assertEqual(
            b'hello world\n',
            util.sanitize_terminal_bytes(b'hello world\n'))

    def test_tabs_and_newlines_preserved(self):
        self.assertEqual(
            b'a\tb\nc\rd',
            util.sanitize_terminal_bytes(b'a\tb\nc\rd'))

    def test_csi_color_sequence_stripped(self):
        self.assertEqual(
            b'OK Finished',
            util.sanitize_terminal_bytes(b'\x1b[0;32mOK\x1b[0m Finished'))

    def test_osc_set_window_title_stripped(self):
        # OSC 0;title BEL — used to set the terminal window title.
        self.assertEqual(
            b'after',
            util.sanitize_terminal_bytes(b'\x1b]0;pwn\x07after'))

    def test_osc_terminated_by_st_stripped(self):
        self.assertEqual(
            b'after',
            util.sanitize_terminal_bytes(b'\x1b]0;pwn\x1b\\after'))

    def test_dcs_stripped(self):
        self.assertEqual(
            b'tail',
            util.sanitize_terminal_bytes(b'\x1bPpayload\x1b\\tail'))

    def test_lone_escape_dropped(self):
        # ESC followed by a single Fe byte (e.g. ESC c — full reset).
        self.assertEqual(
            b'after',
            util.sanitize_terminal_bytes(b'\x1bcafter'))

    def test_other_c0_controls_stripped(self):
        # NUL, BS, VT, FF, SO, SI, etc. removed; \t \n \r preserved (above).
        self.assertEqual(
            b'ab',
            util.sanitize_terminal_bytes(b'a\x00\x01\x02\x07\x08\x0bb'))

    def test_c1_controls_stripped(self):
        self.assertEqual(
            b'ab',
            util.sanitize_terminal_bytes(b'a\x80\x9bb'))

    def test_del_stripped(self):
        self.assertEqual(
            b'ab',
            util.sanitize_terminal_bytes(b'a\x7fb'))

    def test_empty_input(self):
        self.assertEqual(b'', util.sanitize_terminal_bytes(b''))

    def test_large_input_completes(self):
        # Smoke test for ReDoS resistance. The patterns use disjoint
        # character classes and bounded `[^\x07\x1b]*` / `[^\x1b]*` runs,
        # so backtracking is linear; verify a 1 MB worst-case-shaped input
        # finishes and produces the expected output.
        chunk = b'\x1b[' + b'0;' * 50 + b'm' + b'a'
        payload = chunk * 10000
        self.assertGreater(len(payload), 1_000_000)
        self.assertEqual(b'a' * 10000, util.sanitize_terminal_bytes(payload))


class PrintableTestCase(testtools.TestCase):
    """What reaches the terminal, when something else wrote part of it.

    Much of what this client renders came from somewhere other than the
    person reading it: a verification URI and an error description from
    a semi-trusted identity provider, and a namespace's fields and a
    key's name, scopes and provenance from a cluster. An escape sequence
    in any of them would let the sender paint over the rest of the
    output.

    The neighbour above is the bytes equivalent for a VM's console, with
    the harder job of removing a whole sequence rather than disarming
    one. These tests are here rather than in the auth command group's
    because this is where the function lives.
    """

    def test_control_characters_do_not_reach_the_terminal(self):
        self.assertEqual(
            '[31mnot really red',
            util.printable('\x1b[31mnot really red'))

    def test_a_carriage_return_cannot_overwrite_the_line(self):
        self.assertEqual('realHarmless', util.printable('real\rHarmless'))

    def test_the_c1_range_and_delete_go_too(self):
        self.assertEqual('ab', util.printable('a\x9b\x7fb'))

    def test_layout_survives(self):
        # A login's messages are laid out with these, so stripping them
        # would make its instructions run together.
        self.assertEqual('one\ntwo\tthree',
                         util.printable('one\ntwo\tthree'))

    def test_ordinary_text_is_untouched(self):
        self.assertEqual(
            'To log in, open https://idp.example.com/activate',
            util.printable('To log in, open https://idp.example.com/activate'))

    def test_single_line_turns_the_layout_into_spaces(self):
        # A caller printing one record per line has no layout to keep: a
        # surviving newline there is a second record rather than a line
        # break, and a value which forges one is a wrong answer the
        # reader cannot tell from a right one.
        self.assertEqual('one two three',
                         util.printable('one\ntwo\tthree', single_line=True))

    def test_single_line_still_escapes(self):
        self.assertEqual('[2Jcleared',
                         util.printable('\x1b[2Jcleared', single_line=True))

    def test_single_line_leaves_ordinary_text_alone(self):
        self.assertEqual('blob.read blob.write',
                         util.printable('blob.read blob.write',
                                        single_line=True))

    def test_the_bidi_overrides_and_isolates_go(self):
        """Trojan Source, CVE-2021-42574, in a rendered field.

        These reorder what a terminal displays without changing what was
        sent, so a name can be made to read as a different one, and an
        override left unterminated carries past the end of the field.
        They are outside C0, DEL and C1, so the ordinal test does not
        see them and they need naming.
        """
        for control in ('\u202a', '\u202b', '\u202c', '\u202d', '\u202e',
                        '\u2066', '\u2067', '\u2068', '\u2069'):
            for single_line in (False, True):
                self.assertEqual(
                    'ab',
                    util.printable('a%sb' % control, single_line=single_line),
                    '%r single_line=%s' % (control, single_line))

    def test_the_unicode_line_separators_go(self):
        # The record forging single_line() exists to stop, spelled in a
        # character the newline test does not see: several pagers and
        # editors break a line on these. Dropped in both modes, because
        # nothing in this client lays anything out with them.
        for control in ('\u2028', '\u2029'):
            for single_line in (False, True):
                self.assertEqual(
                    'ab',
                    util.printable('a%sb' % control, single_line=single_line),
                    '%r single_line=%s' % (control, single_line))

    def test_ordinary_non_ascii_text_survives(self):
        # The rule names the characters a terminal acts on, not
        # everything above ASCII: a namespace or a metadata value in
        # another script is not a threat and must not be mangled.
        for text in ('namespace-\u00e9t\u00e9', '\u05e9\u05dc\u05d5\u05dd',
                     '\u30c6\u30b9\u30c8', 'co\u00fbt: 10\u20ac'):
            for single_line in (False, True):
                self.assertEqual(
                    text, util.printable(text, single_line=single_line), text)


class FieldTestCase(testtools.TestCase):
    """util.field() is the one spelling every rendered field uses.

    It exists as a function rather than as a line each command group
    writes for itself: printable() moved to this module because two
    copies of an escaping rule is how one of them stops matching, and a
    per-module wrapper is that bug one level up. The command groups bind
    the name rather than redefining it, which is what these tests pin.
    """

    def test_a_field_is_printable_in_single_line_mode(self):
        for value in ('one\ntwo\tthree', '\x1b[2Jcleared', 'a\u2028b',
                      'a\u202eb', 'ordinary', 'blob.read blob.write'):
            self.assertEqual(util.printable(value, single_line=True),
                             util.field(value), value)

    def test_a_field_renders_a_number(self):
        # An event's duration and a claim's limits arrive as numbers,
        # and a renderer passes them through the same call as a name.
        self.assertEqual('1.5', util.field(1.5))
        self.assertEqual('', util.field(''))

    def test_both_command_groups_use_the_shared_function(self):
        # Not a copy each, which is what this round removed: a copy is
        # free to stop matching the other, and #471 would make nine
        # more of them.
        from shakenfist_client.commandline import auth
        from shakenfist_client.commandline import namespace

        self.assertIs(util.field, namespace._field)
        self.assertIs(util.field, auth._field)
        self.assertIs(util.printable, auth._printable)


class SpecBooleanTestCase(testtools.TestCase):
    """util.spec_boolean() reads a boolean the way the API does.

    The sets are marshmallow's, because the server reads a caller's
    boolean with validation.declared_boolean(), which is keyed on
    fields.Boolean.truthy and .falsy. An unknown spelling comes back as
    None so the caller can refuse it rather than resolve it (issue #401).
    """

    def test_true_spellings(self):
        for value in ('1', 't', 'T', 'true', 'True', 'TRUE', 'y', 'Y',
                      'yes', 'Yes', 'YES', 'on', 'On', 'ON'):
            self.assertIs(True, util.spec_boolean(value), value)

    def test_false_spellings(self):
        for value in ('0', 'f', 'F', 'false', 'False', 'FALSE', 'n', 'N',
                      'no', 'No', 'NO', 'off', 'Off', 'OFF'):
            self.assertIs(False, util.spec_boolean(value), value)

    def test_unknown_spellings_are_none(self):
        # Including the mixed case marshmallow itself does not accept, so
        # this client and the cluster refuse the same set.
        for value in ('maybe', 'tRuE', 'FaLsE', '', '2', 'oui', None):
            self.assertIsNone(util.spec_boolean(value), value)

    def test_a_real_boolean_passes_through(self):
        self.assertIs(True, util.spec_boolean(True))
        self.assertIs(False, util.spec_boolean(False))


class UploadArtifactWithProgressTestCase(testtools.TestCase):
    """The upload helpers are the only callers of upload_artifact().

    Without artifact_type carried through them, the parameter is
    unreachable from anything but a direct apiclient call, which is how
    it came to be dead in the first place (issue #430).
    """

    def _upload(self, **kwargs):
        client = mock.Mock()
        client.create_upload.return_value = {'uuid': 'up-uuid', 'node': 'sf-1'}
        sent = []

        def send_upload(upload_uuid, data):
            sent.append(data)
            return sum(len(d) for d in sent)

        client.send_upload.side_effect = send_upload
        body = b'some artifact bytes'
        util.upload_artifact_with_progress_file_like_object(
            client, 'name', io.BytesIO(body), len(body), None, **kwargs)
        return client.upload_artifact.call_args.kwargs

    def test_artifact_type_reaches_the_client(self):
        self.assertEqual('other', self._upload(artifact_type='other')['artifact_type'])

    def test_artifact_type_defaults_to_image(self):
        self.assertEqual('image', self._upload()['artifact_type'])

    def test_artifact_type_reaches_the_client_from_a_path(self):
        # The path wrapper is the one the CLI calls; it has its own
        # keyword list, so carrying the type through only the file like
        # object helper would leave the CLI's route unable to name one.
        client = mock.Mock()
        client.create_upload.return_value = {'uuid': 'up-uuid', 'node': 'sf-1'}
        sent = []

        def send_upload(upload_uuid, data):
            sent.append(data)
            return sum(len(d) for d in sent)

        client.send_upload.side_effect = send_upload
        with tempfile.NamedTemporaryFile(delete=False) as source:
            source.write(b'some artifact bytes')
            name = source.name
        self.addCleanup(os.unlink, name)

        util.upload_artifact_with_progress(
            client, 'name', name, None, artifact_type='other')

        self.assertEqual(
            'other',
            client.upload_artifact.call_args.kwargs['artifact_type'])

    def test_an_unsupported_type_is_refused_before_anything_is_sent(self):
        # Client.upload_artifact() checks the capability again when it
        # builds the body, on the last line of the helper -- which is
        # after every byte has crossed the network, leaving the caller
        # with an orphaned upload and nothing they could have done
        # differently. instance upload hoists its own capability check to
        # the top of the command for the same reason, and
        # test_the_warning_precedes_the_upload pins that one.
        client = mock.Mock()
        client.create_upload.return_value = {'uuid': 'up-uuid', 'node': 'sf-1'}
        client.verify_artifact_type.side_effect = apiclient.IncapableException(
            'no artifact-upload-types here')

        body = b'some artifact bytes'
        self.assertRaises(
            apiclient.IncapableException,
            util.upload_artifact_with_progress_file_like_object,
            client, 'name', io.BytesIO(body), len(body), None,
            artifact_type='other')

        client.create_upload.assert_not_called()
        client.send_upload.assert_not_called()
        client.upload_artifact.assert_not_called()

    def test_the_refusal_also_precedes_a_read_of_the_file(self):
        # The path wrapper opens the file and stats it before handing it
        # on, so the refusal is only early for a caller who passes a
        # path if it happens before the transfer rather than before the
        # open -- the open is cheap, the upload is not.
        client = mock.Mock()
        client.create_upload.return_value = {'uuid': 'up-uuid', 'node': 'sf-1'}
        client.verify_artifact_type.side_effect = apiclient.IncapableException(
            'no artifact-upload-types here')

        with tempfile.NamedTemporaryFile(delete=False) as source:
            source.write(b'some artifact bytes')
            name = source.name
        self.addCleanup(os.unlink, name)

        self.assertRaises(
            apiclient.IncapableException,
            util.upload_artifact_with_progress,
            client, 'name', name, None, artifact_type='other')

        client.send_upload.assert_not_called()
