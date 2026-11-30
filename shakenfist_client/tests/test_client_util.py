import testtools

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
