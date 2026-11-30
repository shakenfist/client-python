import json
import os
import shutil
import stat
import tempfile
from unittest import mock

import testtools

from shakenfist_client import credentials


# Deliberately unconvincing. A credential scanner runs over this
# repository's history with a positive control, and a fixture which
# looks like a real namespace key is a finding whether or not it ever
# unlocked anything.
CLUSTER = 'http://localhost:13000'
OTHER_CLUSTER = 'http://elsewhere:13000'
FAKE_KEY = 'not-a-key-1'
OTHER_FAKE_KEY = 'not-a-key-2'


def minted(namespace='ci', key_name='corporate-aaaa', key=FAKE_KEY,
           expiry=None, scopes=None):
    """One entry shaped as the cluster's mint returns it."""
    return {
        'namespace': namespace,
        'key_name': key_name,
        'key': key,
        'expiry': expiry,
        'scopes': scopes if scopes is not None else ['blob.read'],
    }


def cached(apiurl=CLUSTER, **kwargs):
    """One entry shaped as this module stores it."""
    entry = minted(**kwargs)
    entry['apiurl'] = apiurl
    return entry


class CredentialsPathTestCase(testtools.TestCase):
    def test_xdg_config_home_is_honoured(self):
        with mock.patch.dict(os.environ, {'XDG_CONFIG_HOME': '/xdg'}):
            self.assertEqual('/xdg/shakenfist/credentials.json',
                             credentials.credentials_path())

    def test_home_is_the_fallback(self):
        environ = dict(os.environ)
        environ.pop('XDG_CONFIG_HOME', None)
        with mock.patch.dict(os.environ, environ, clear=True):
            with mock.patch('os.path.expanduser', return_value='/home/fake'):
                self.assertEqual('/home/fake/.config/shakenfist/credentials.json',
                                 credentials.credentials_path())

    def test_an_explicit_path_wins(self):
        with mock.patch.dict(os.environ, {'XDG_CONFIG_HOME': '/xdg'}):
            self.assertEqual('/elsewhere/creds.json',
                             credentials.credentials_path('/elsewhere/creds.json'))


class CredentialsTestCase(testtools.TestCase):
    def setUp(self):
        super().setUp()
        # Never the real ~/.config/shakenfist: every call here is
        # given an explicit path inside a temporary directory, which is
        # why the module takes one.
        self.tempdir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tempdir, True)
        self.directory = os.path.join(self.tempdir, 'shakenfist')
        self.path = os.path.join(self.directory, 'credentials.json')

    def mode_of(self, path):
        return stat.S_IMODE(os.stat(path).st_mode)

    def write_raw(self, content, mode=0o600):
        os.makedirs(self.directory, exist_ok=True)
        os.chmod(self.directory, 0o700)
        with open(self.path, 'w') as f:
            f.write(content)
        os.chmod(self.path, mode)

    def read_raw(self):
        with open(self.path) as f:
            return f.read()

    # The modes, which are the whole of what protects a namespace key
    # at rest.
    def test_the_file_is_created_owner_only(self):
        credentials.write_credentials([cached()], path=self.path)
        # Compared against the constant rather than against a literal,
        # because nothing in the write path reads that constant --
        # mkstemp() is what creates the file -- so this assertion is the
        # only thing which stops the mode this module documents and the
        # mode it actually produces from drifting apart.
        self.assertEqual(credentials.CACHE_FILE_MODE, self.mode_of(self.path))

    def test_the_directory_is_created_owner_only(self):
        credentials.write_credentials([cached()], path=self.path)
        self.assertEqual(credentials.CACHE_DIRECTORY_MODE, self.mode_of(self.directory))

    def test_the_temporary_file_is_created_owner_only_beside_the_cache(self):
        # The mode matters on the temporary file as much as on the
        # final one -- the secret is in it -- and it has to be in the
        # same directory, because a rename across filesystems is not
        # atomic.
        seen = []
        real_mkstemp = tempfile.mkstemp

        def recording_mkstemp(*args, **kwargs):
            fd, name = real_mkstemp(*args, **kwargs)
            seen.append((os.path.dirname(name), self.mode_of(name)))
            return fd, name

        with mock.patch('shakenfist_client.credentials.tempfile.mkstemp',
                        recording_mkstemp):
            credentials.write_credentials([cached()], path=self.path)

        self.assertEqual([(self.directory, 0o600)], seen)

    def test_an_existing_directory_keeps_its_mode(self):
        # 0750 is not what this module would have created, but it
        # grants nobody else a way in, so it is not refused either.
        os.makedirs(self.directory)
        os.chmod(self.directory, 0o750)
        credentials.write_credentials([cached()], path=self.path)
        self.assertEqual(0o750, self.mode_of(self.directory))
        self.assertEqual(0o600, self.mode_of(self.path))

    def test_a_group_writable_directory_is_refused(self):
        os.makedirs(self.directory)
        os.chmod(self.directory, 0o770)
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.write_credentials,
                              [cached()], path=self.path)
        self.assertIn(self.directory, str(e))
        self.assertFalse(os.path.exists(self.path))

    def test_a_group_writable_directory_is_refused_on_read(self):
        credentials.write_credentials([cached()], path=self.path)
        os.chmod(self.directory, 0o770)
        self.addCleanup(os.chmod, self.directory, 0o700)
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.read_credentials, path=self.path)
        self.assertIn(self.directory, str(e))

    def test_a_readable_file_is_refused_and_names_itself(self):
        self.write_raw(json.dumps({'version': 1, 'credentials': [cached()],
                                   'current': None}), mode=0o644)
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.read_credentials, path=self.path)
        self.assertIn(self.path, str(e))
        self.assertIn('0644', str(e))
        # Refused, not used: nothing of the secret is in the message.
        self.assertNotIn(FAKE_KEY, str(e))

    def test_every_group_and_other_bit_is_refused(self):
        document = json.dumps({'version': 1, 'credentials': [], 'current': None})
        for mode in (0o640, 0o620, 0o610, 0o604, 0o602, 0o601, 0o660,
                     0o644, 0o666):
            self.write_raw(document, mode=mode)
            self.assertRaises(credentials.CredentialCacheException,
                              credentials.read_credentials, path=self.path)

    def test_owner_only_modes_are_accepted(self):
        document = json.dumps({'version': 1, 'credentials': [], 'current': None})
        for mode in (0o600, 0o400):
            self.write_raw(document, mode=mode)
            self.assertEqual([], credentials.read_credentials(path=self.path)['credentials'])

    # A missing file, a corrupt one, and one from the future.
    def test_a_missing_file_is_not_an_error(self):
        self.assertIsNone(credentials.read_credentials(path=self.path))
        self.assertEqual([], credentials.credentials_for_apiurl(CLUSTER, path=self.path))
        self.assertIsNone(credentials.current_credential(path=self.path))
        self.assertEqual(0, credentials.delete_credentials(path=self.path))

    def test_a_truncated_file_is_refused_not_a_traceback(self):
        self.write_raw('{"version": 1, "credentials": [{"namespa')
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.read_credentials, path=self.path)
        self.assertIn(self.path, str(e))

    def test_an_empty_file_is_refused(self):
        self.write_raw('')
        self.assertRaises(credentials.CredentialCacheException,
                          credentials.read_credentials, path=self.path)

    def test_a_file_which_is_not_an_object_is_refused(self):
        self.write_raw(json.dumps([cached()]))
        self.assertRaises(credentials.CredentialCacheException,
                          credentials.read_credentials, path=self.path)

    def test_a_file_with_no_version_is_refused(self):
        self.write_raw(json.dumps({'credentials': [], 'current': None}))
        self.assertRaises(credentials.CredentialCacheException,
                          credentials.read_credentials, path=self.path)

    def test_a_file_with_no_credential_list_is_refused(self):
        self.write_raw(json.dumps({'version': 1, 'current': None}))
        self.assertRaises(credentials.CredentialCacheException,
                          credentials.read_credentials, path=self.path)

    def test_a_credential_with_no_cluster_is_refused(self):
        # Which is the point of recording one: a key with no cluster
        # could be presented to a cluster which never issued it.
        entry = cached()
        del entry['apiurl']
        self.write_raw(json.dumps({'version': 1, 'credentials': [entry],
                                   'current': None}))
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.read_credentials, path=self.path)
        self.assertIn('apiurl', str(e))

    def test_a_credential_with_an_unusable_expiry_is_refused(self):
        self.write_raw(json.dumps(
            {'version': 1, 'credentials': [cached(expiry='soon')],
             'current': None}))
        self.assertRaises(credentials.CredentialCacheException,
                          credentials.read_credentials, path=self.path)

    def test_a_newer_format_version_is_refused(self):
        document = json.dumps(
            {'version': credentials.CACHE_FORMAT_VERSION + 1,
             'credentials': [cached()], 'current': None})
        self.write_raw(document)
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.read_credentials, path=self.path)
        self.assertIn(self.path, str(e))
        self.assertIn(str(credentials.CACHE_FORMAT_VERSION + 1), str(e))
        # And not overwritten: a newer client may hold credentials in
        # fields this one does not know about. This is the one refusal
        # a login may not override, so it is not the replaceable kind.
        self.assertEqual(document, self.read_raw())
        self.assertNotIsInstance(e, credentials.CredentialCacheUnusable)

    def test_an_unknown_older_format_version_is_refused(self):
        # Refused to read, but replaceable: an older format holds
        # nothing a fresh login needs to preserve.
        self.write_raw(json.dumps({'version': 0, 'credentials': [],
                                   'current': None}))
        self.assertRaises(credentials.CredentialCacheUnusable,
                          credentials.read_credentials, path=self.path)

    # Expiry.
    def test_an_expired_credential_is_dropped_on_read(self):
        live = cached(namespace='ops', key_name='corporate-bbbb',
                      key=OTHER_FAKE_KEY, expiry=2000.0)
        dead = cached(namespace='ci', key_name='corporate-aaaa',
                      key=FAKE_KEY, expiry=900.0)
        credentials.write_credentials([live, dead], path=self.path)

        cache = credentials.read_credentials(path=self.path, now=1000.0)
        self.assertEqual([live], cache['credentials'])
        self.assertEqual([live], credentials.credentials_for_apiurl(
            CLUSTER, path=self.path, now=1000.0))

    def test_a_credential_expiring_exactly_now_is_dropped(self):
        credentials.write_credentials([cached(expiry=1000.0)], path=self.path)
        self.assertEqual([], credentials.read_credentials(
            path=self.path, now=1000.0)['credentials'])

    def test_a_credential_with_no_expiry_is_kept(self):
        entry = cached(expiry=None)
        credentials.write_credentials([entry], path=self.path)
        self.assertEqual([entry], credentials.read_credentials(
            path=self.path, now=1000.0)['credentials'])

    def test_a_selection_naming_an_expired_credential_is_dropped(self):
        entry = cached(expiry=900.0)
        credentials.write_credentials(
            [entry], current={'apiurl': CLUSTER, 'namespace': 'ci',
                              'key_name': 'corporate-aaaa'},
            path=self.path)
        self.assertIsNone(credentials.read_credentials(
            path=self.path, now=1000.0)['current'])
        self.assertIsNone(credentials.current_credential(
            path=self.path, now=1000.0))

    def test_reading_does_not_rewrite_the_file(self):
        # Dropping an expired credential from what a read returns is
        # not permission to rewrite someone's file underneath them.
        credentials.write_credentials([cached(expiry=900.0)], path=self.path)
        before = self.read_raw()
        credentials.read_credentials(path=self.path, now=1000.0)
        self.assertEqual(before, self.read_raw())

    def test_a_login_takes_the_expired_entries_with_it(self):
        # Reading does not repair the file, so a dead secret stays on disk
        # until something writes the cache. Nothing purges on its own, and
        # nothing needs to: every path which writes builds its document
        # from read_credentials(), which has already dropped what expired.
        # This is that property for a login, and the expired entry is
        # against another cluster so that it is the expiry doing the work
        # rather than this cluster's entries being replaced wholesale.
        stale = cached(apiurl=OTHER_CLUSTER, namespace='ops',
                       key_name='corporate-bbbb', key=OTHER_FAKE_KEY,
                       expiry=900.0)
        credentials.write_credentials([stale], path=self.path)
        self.assertIn(OTHER_FAKE_KEY, self.read_raw())

        credentials.store_credential_set(
            CLUSTER, [minted(expiry=2000.0)], path=self.path, now=1000.0)

        self.assertNotIn(OTHER_FAKE_KEY, self.read_raw())
        self.assertIn(FAKE_KEY, self.read_raw())

    def test_a_selection_takes_the_expired_entries_with_it(self):
        # The same property for the other verb which writes.
        stale = cached(apiurl=OTHER_CLUSTER, namespace='ops',
                       key_name='corporate-bbbb', key=OTHER_FAKE_KEY,
                       expiry=900.0)
        live = cached(expiry=2000.0)
        credentials.write_credentials([stale, live], path=self.path)

        credentials.select_current(CLUSTER, 'ci', path=self.path, now=1000.0)

        self.assertNotIn(OTHER_FAKE_KEY, self.read_raw())
        self.assertIn(FAKE_KEY, self.read_raw())

    # The atomic write.
    def test_a_failed_write_leaves_the_previous_cache_intact(self):
        credentials.write_credentials(
            [cached()], current={'apiurl': CLUSTER, 'namespace': 'ci'},
            path=self.path)
        before = self.read_raw()

        with mock.patch('shakenfist_client.credentials.json.dump',
                        side_effect=OSError(28, 'No space left on device')):
            self.assertRaises(
                credentials.CredentialCacheException,
                credentials.write_credentials,
                [cached(namespace='ops', key_name='corporate-bbbb',
                        key=OTHER_FAKE_KEY)],
                path=self.path)

        self.assertEqual(before, self.read_raw())
        self.assertEqual(['credentials.json'], os.listdir(self.directory))

    def test_a_failed_directory_sync_does_not_claim_the_write_failed(self):
        # The one point in this function where a refusal would be a lie.
        # The directory sync happens after os.replace(), so by then the new
        # cache is in place: a failure there is a write which succeeded with
        # a weaker durability guarantee than was asked for, not a write
        # which did not happen. Refusing would say "any previous cache is
        # unchanged", and login turns that into telling the person that none
        # of their credentials were kept -- about secrets the cluster will
        # never issue again.
        real_open = os.open

        def refuse_the_directory(path, *args, **kwargs):
            if path == self.directory:
                raise OSError(13, 'Permission denied')
            return real_open(path, *args, **kwargs)

        with mock.patch('shakenfist_client.credentials.os.open',
                        side_effect=refuse_the_directory):
            credentials.write_credentials([cached()], path=self.path)

        self.assertIn(FAKE_KEY, self.read_raw())
        self.assertEqual(['credentials.json'], os.listdir(self.directory))

    def test_a_successful_write_leaves_no_temporary_file(self):
        credentials.write_credentials([cached()], path=self.path)
        credentials.write_credentials([cached()], path=self.path)
        self.assertEqual(['credentials.json'], os.listdir(self.directory))

    def test_a_write_into_an_unwritable_directory_refuses(self):
        # Which is also what a hostile umask produces: a umask with
        # owner bits in it leaves a directory this module cannot write
        # into, and that has to be a message rather than a traceback.
        credentials.write_credentials([cached()], path=self.path)
        os.chmod(self.directory, 0o500)
        self.addCleanup(os.chmod, self.directory, 0o700)

        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.write_credentials,
                              [cached(namespace='ops', key_name='corporate-bbbb',
                                      key=OTHER_FAKE_KEY)],
                              path=self.path)
        self.assertIn(self.path, str(e))
        self.assertIn(FAKE_KEY, self.read_raw())

    def test_the_file_mode_comes_from_the_constant(self):
        # CACHE_FILE_MODE used to be passed to nothing: the mode came
        # from mkstemp()'s internal 0600, the two agreed, and changing
        # the constant did nothing at all. It is set on the descriptor
        # now, so a permissive mkstemp is corrected rather than merely
        # detected by the verification below.
        real_mkstemp = tempfile.mkstemp

        def permissive_mkstemp(*args, **kwargs):
            fd, name = real_mkstemp(*args, **kwargs)
            os.chmod(name, 0o644)
            return fd, name

        with mock.patch('shakenfist_client.credentials.tempfile.mkstemp',
                        permissive_mkstemp):
            credentials.write_credentials([cached()], path=self.path)

        self.assertEqual(
            credentials.CACHE_FILE_MODE,
            stat.S_IMODE(os.stat(self.path).st_mode))

    def test_the_descriptor_is_closed_when_setting_the_mode_fails(self):
        """A refused fchmod must not leak the descriptor mkstemp opened.

        The call can fail for reasons that have nothing to do with this
        code: EPERM on some filesystems, EROFS, a sandbox refusing it.
        It used to run between mkstemp() and os.fdopen(), so the OSError
        became a CredentialCacheException with the descriptor still open
        -- the only path in write_credentials() where that was true.
        sf-client exits straight afterwards, but write_credentials() is
        library surface an embedder can call in a loop.

        The fix is that the call happens inside the fdopen() whose
        context manager closes the descriptor on the way out, so a
        version which raises before reaching fdopen fails this test.
        Nothing reopens a descriptor between the close and the check, so
        the number cannot have been reused.
        """
        seen = []
        real_mkstemp = tempfile.mkstemp

        def recording_mkstemp(*args, **kwargs):
            fd, name = real_mkstemp(*args, **kwargs)
            seen.append(fd)
            return fd, name

        def refuse(fd, mode):
            raise OSError(1, 'Operation not permitted')

        with mock.patch.object(credentials.tempfile, 'mkstemp',
                               recording_mkstemp):
            with mock.patch.object(credentials, '_FCHMOD', refuse):
                e = self.assertRaises(credentials.CredentialCacheException,
                                      credentials.write_credentials,
                                      [cached()], path=self.path)

        self.assertIn(self.path, str(e))
        self.assertIn('Operation not permitted', str(e))
        self.assertIn('Any previous cache is unchanged', str(e))

        self.assertEqual(1, len(seen))
        self.assertRaises(OSError, os.fstat, seen[0])

        # And nothing was left behind: no cache, and no temporary file.
        self.assertFalse(os.path.exists(self.path))
        self.assertEqual(
            [], [n for n in os.listdir(os.path.dirname(self.path))
                 if n.startswith(credentials.TEMPORARY_PREFIX)])

    def test_the_mode_is_set_before_the_document_is_written(self):
        """Both stated properties survive the move inside the fdopen().

        The mode is set on the descriptor rather than on the path, so
        there is no instant where the file exists at a mode nobody
        chose; and it is set before the first write, so the secret is
        never in a file at the wrong mode. Moving the call inside
        os.fdopen() keeps the first only if it is still handed a
        descriptor, and the second only if it stays ahead of
        json.dump().

        The ordering is observed on json.dump() and not on the file's
        size, which was the first attempt and does not work: the write
        goes into Python's buffer, so the descriptor still reports zero
        bytes when the document has already been handed over. A mutant
        which moves the fchmod after the dump survives a size check and
        fails this one.
        """
        order = []
        real_dump = credentials.json.dump
        real_fchmod = credentials._FCHMOD

        def recording_dump(*args, **kwargs):
            order.append('dump')
            return real_dump(*args, **kwargs)

        def recording_fchmod(fd, mode):
            # Recorded with what it was given, so that a version which
            # chmod'd the path instead would not look the same.
            order.append(('fchmod', os.fstat(fd).st_ino, mode))
            return real_fchmod(fd, mode)

        with mock.patch.object(credentials.json, 'dump', recording_dump):
            with mock.patch.object(credentials, '_FCHMOD', recording_fchmod):
                credentials.write_credentials([cached()], path=self.path)

        self.assertEqual(2, len(order), order)
        self.assertEqual('dump', order[1], order)

        what, inode, mode = order[0]
        self.assertEqual('fchmod', what)
        self.assertEqual(credentials.CACHE_FILE_MODE, mode)
        # The descriptor it was handed is the file which became the
        # cache, which is what "on the descriptor" means here.
        self.assertEqual(os.stat(self.path).st_ino, inode)

        self.assertEqual(
            credentials.CACHE_FILE_MODE,
            stat.S_IMODE(os.stat(self.path).st_mode))
        self.assertTrue(os.path.getsize(self.path) > 0)

    def test_a_platform_without_fchmod_refuses_rather_than_tracebacks(self):
        """Every failure in this module arrives as a CredentialCacheException.

        os.fchmod does not exist on Windows, so an unguarded call would
        be the one failure here which arrived as an AttributeError
        naming nothing. The cache is unusable on that platform either
        way -- os.stat reports 0666 for a writable file, which is what
        the verification refuses on -- so what the guard decides is
        whether that arrives as this module's refusal or as a
        traceback.
        """
        # Patched on this module rather than by deleting os.fchmod.
        # The deletion worked, but it was visible process-wide for the
        # duration -- to a logging handler, another library's cleanup,
        # a runner plugin -- and a hard interpreter exit mid-test would
        # have left the real os module without a POSIX function. This
        # is also what the module does on Windows: the attribute is
        # absent, so getattr() leaves _FCHMOD None.
        absent = mock.patch.object(credentials, '_FCHMOD', None)
        absent.start()
        self.addCleanup(absent.stop)

        real_mkstemp = tempfile.mkstemp

        def permissive_mkstemp(*args, **kwargs):
            fd, name = real_mkstemp(*args, **kwargs)
            os.chmod(name, 0o644)
            return fd, name

        with mock.patch('shakenfist_client.credentials.tempfile.mkstemp',
                        permissive_mkstemp):
            e = self.assertRaises(credentials.CredentialCacheException,
                                  credentials.write_credentials,
                                  [cached()], path=self.path)

        self.assertIn(self.path, str(e))
        self.assertIn('0644', str(e))

    def test_a_write_which_cannot_verify_the_mode_refuses(self):
        # The mode of the temporary file is verified rather than
        # assumed, so that a platform where neither mkstemp() nor
        # fchmod() produced an owner-only file would be a refusal and
        # not a leak. Both have to be defeated to reach it now, which is
        # what makes this a backstop rather than the guard: the test
        # above is the guard.
        real_mkstemp = tempfile.mkstemp

        def permissive_mkstemp(*args, **kwargs):
            fd, name = real_mkstemp(*args, **kwargs)
            os.chmod(name, 0o644)
            return fd, name

        with mock.patch('shakenfist_client.credentials.tempfile.mkstemp',
                        permissive_mkstemp), \
                mock.patch.object(credentials, '_FCHMOD', mock.Mock()):
            self.assertRaises(credentials.CredentialCacheException,
                              credentials.write_credentials,
                              [cached()], path=self.path)

        self.assertFalse(os.path.exists(self.path))
        self.assertEqual([], os.listdir(self.directory))

    def test_a_directory_created_with_the_wrong_mode_refuses(self):
        # The mode of a directory this module created is verified rather
        # than assumed, for the same reason the temporary file's is: a
        # filesystem which grants more than mkdir() was asked for -- a
        # default ACL, an unusual mount -- has to be a refusal, and not a
        # credential written where other users can reach it.
        real_mkdir = os.mkdir

        def permissive_mkdir(path, *args, **kwargs):
            real_mkdir(path)
            os.chmod(path, 0o755)

        with mock.patch('shakenfist_client.credentials.os.mkdir',
                        permissive_mkdir):
            e = self.assertRaises(credentials.CredentialCacheException,
                                  credentials.write_credentials,
                                  [cached()], path=self.path)

        self.assertIn(self.directory, str(e))
        self.assertIn('0755', str(e))
        self.assertFalse(os.path.exists(self.path))

    # Writing a credential set, and the selection.
    def test_a_sole_credential_becomes_the_selection(self):
        result = credentials.store_credential_set(
            CLUSTER, [minted(expiry=2000.0)], path=self.path, now=1000.0)

        self.assertEqual({'apiurl': CLUSTER, 'namespace': 'ci',
                          'key_name': 'corporate-aaaa'}, result['current'])
        current = credentials.current_credential(path=self.path, now=1000.0)
        self.assertEqual(CLUSTER, current['apiurl'])
        self.assertEqual(FAKE_KEY, current['key'])

    def test_the_cluster_is_recorded_against_every_credential(self):
        credentials.store_credential_set(
            CLUSTER,
            [minted(expiry=2000.0),
             minted(namespace='ops', key_name='corporate-bbbb',
                    key=OTHER_FAKE_KEY, expiry=2000.0)],
            path=self.path, now=1000.0)

        cache = credentials.read_credentials(path=self.path, now=1000.0)
        self.assertEqual([CLUSTER, CLUSTER],
                         [c['apiurl'] for c in cache['credentials']])

    def test_several_credentials_leave_the_selection_unmade(self):
        result = credentials.store_credential_set(
            CLUSTER,
            [minted(expiry=2000.0),
             minted(namespace='ops', key_name='corporate-bbbb',
                    key=OTHER_FAKE_KEY, expiry=2000.0)],
            path=self.path, now=1000.0)
        self.assertIsNone(result['current'])
        self.assertIsNone(credentials.current_credential(path=self.path, now=1000.0))

    def test_a_named_namespace_is_selected_from_several(self):
        result = credentials.store_credential_set(
            CLUSTER,
            [minted(expiry=2000.0),
             minted(namespace='ops', key_name='corporate-bbbb',
                    key=OTHER_FAKE_KEY, expiry=2000.0)],
            namespace='ops', path=self.path)
        self.assertEqual('ops', result['current']['namespace'])

    def test_a_second_login_replaces_only_that_clusters_credentials(self):
        credentials.store_credential_set(
            OTHER_CLUSTER, [minted(key=OTHER_FAKE_KEY, expiry=2000.0)],
            path=self.path, now=1000.0)
        credentials.store_credential_set(
            CLUSTER, [minted(key=FAKE_KEY, expiry=2000.0)], path=self.path,
            now=1000.0)
        credentials.store_credential_set(
            CLUSTER, [minted(key_name='corporate-cccc', key='not-a-key-3',
                             expiry=2000.0)],
            path=self.path, now=1000.0)

        cache = credentials.read_credentials(path=self.path, now=1000.0)
        self.assertEqual(
            [(OTHER_CLUSTER, 'corporate-aaaa'), (CLUSTER, 'corporate-cccc')],
            [(c['apiurl'], c['key_name']) for c in cache['credentials']])

    def test_a_login_elsewhere_leaves_another_clusters_selection(self):
        credentials.store_credential_set(
            OTHER_CLUSTER, [minted(key=OTHER_FAKE_KEY, expiry=2000.0)],
            path=self.path, now=1000.0)
        credentials.store_credential_set(
            CLUSTER,
            [minted(expiry=2000.0),
             minted(namespace='ops', key_name='corporate-bbbb',
                    key='not-a-key-3', expiry=2000.0)],
            path=self.path, now=1000.0)

        # Nothing was selected here, so the selection made against the
        # other cluster stands.
        current = credentials.current_credential(path=self.path, now=1000.0)
        self.assertEqual(OTHER_CLUSTER, current['apiurl'])

    def test_a_login_over_an_unreadable_cache_replaces_it(self):
        # The person is holding secrets which will never be issued
        # again, and what was in the file could not be read anyway.
        self.write_raw('{not json at all')
        credentials.store_credential_set(
            CLUSTER, [minted(expiry=2000.0)], path=self.path, now=1000.0)
        self.assertEqual(
            [FAKE_KEY],
            [c['key'] for c in credentials.read_credentials(
                path=self.path, now=1000.0)['credentials']])

    def test_a_login_over_a_newer_cache_refuses_and_keeps_it(self):
        # The counterpart of the test above. A newer client's cache may
        # hold credentials in fields this one cannot see, so a login
        # here must not replace it -- which is the whole reason the
        # replaceable refusals are a separate kind.
        document = json.dumps(
            {'version': credentials.CACHE_FORMAT_VERSION + 1,
             'credentials': [cached()], 'current': None})
        self.write_raw(document)

        self.assertRaises(
            credentials.CredentialCacheException,
            credentials.store_credential_set, CLUSTER,
            [minted(expiry=2000.0)], path=self.path, now=1000.0)
        self.assertEqual(document, self.read_raw())

    def test_a_login_over_a_cache_in_an_unsafe_directory_refuses(self):
        # Writing a fresh secret into a directory other users can
        # write to does not make it safe, so this refuses rather than
        # replacing the file.
        self.write_raw(json.dumps({'version': 1, 'credentials': [cached()],
                                   'current': None}))
        directory = os.path.dirname(self.path)
        os.chmod(directory, 0o770)
        self.addCleanup(os.chmod, directory, 0o700)

        self.assertRaises(
            credentials.CredentialCacheException,
            credentials.store_credential_set, CLUSTER,
            [minted(expiry=2000.0)], path=self.path, now=1000.0)

    def test_the_selection_is_cluster_scoped(self):
        credentials.store_credential_set(
            CLUSTER, [minted(expiry=2000.0)], path=self.path, now=1000.0)
        self.assertIsNotNone(credentials.current_credential(
            apiurl=CLUSTER, path=self.path, now=1000.0))
        self.assertIsNone(credentials.current_credential(
            apiurl=OTHER_CLUSTER, path=self.path, now=1000.0))

    def test_credentials_for_apiurl_answers_for_one_cluster_only(self):
        credentials.store_credential_set(
            CLUSTER, [minted(expiry=2000.0)], path=self.path, now=1000.0)
        credentials.store_credential_set(
            OTHER_CLUSTER, [minted(key=OTHER_FAKE_KEY, expiry=2000.0)],
            path=self.path, now=1000.0)

        self.assertEqual(
            [FAKE_KEY],
            [c['key'] for c in credentials.credentials_for_apiurl(
                CLUSTER, path=self.path, now=1000.0)])
        self.assertEqual([], credentials.credentials_for_apiurl(
            'http://nowhere:13000', path=self.path, now=1000.0))

    def test_select_current_switches_the_selection(self):
        credentials.store_credential_set(
            CLUSTER,
            [minted(expiry=2000.0),
             minted(namespace='ops', key_name='corporate-bbbb',
                    key=OTHER_FAKE_KEY, expiry=2000.0)],
            path=self.path, now=1000.0)

        chosen = credentials.select_current(CLUSTER, 'ops', path=self.path,
                                            now=1000.0)
        self.assertEqual(OTHER_FAKE_KEY, chosen['key'])
        self.assertEqual(
            'ops',
            credentials.current_credential(path=self.path, now=1000.0)['namespace'])

    def test_select_current_refuses_an_unknown_namespace(self):
        credentials.store_credential_set(
            CLUSTER, [minted(expiry=2000.0)], path=self.path, now=1000.0)
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.select_current, CLUSTER, 'nope',
                              path=self.path, now=1000.0)
        self.assertIn('nope', str(e))

    def test_select_current_refuses_an_ambiguous_namespace(self):
        credentials.store_credential_set(
            CLUSTER,
            [minted(expiry=2000.0),
             minted(key_name='corporate-bbbb', key=OTHER_FAKE_KEY,
                    expiry=2000.0)],
            path=self.path, now=1000.0)

        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.select_current, CLUSTER, 'ci',
                              path=self.path, now=1000.0)
        self.assertIn('corporate-aaaa', str(e))
        self.assertIn('corporate-bbbb', str(e))

        chosen = credentials.select_current(CLUSTER, 'ci',
                                            key_name='corporate-bbbb',
                                            path=self.path, now=1000.0)
        self.assertEqual(OTHER_FAKE_KEY, chosen['key'])

    def test_select_current_refuses_an_expired_credential(self):
        credentials.write_credentials([cached(expiry=900.0)], path=self.path)
        self.assertRaises(credentials.CredentialCacheException,
                          credentials.select_current, CLUSTER, 'ci',
                          path=self.path, now=1000.0)

    def test_select_current_with_no_cache_refuses(self):
        self.assertRaises(credentials.CredentialCacheException,
                          credentials.select_current, CLUSTER, 'ci',
                          path=self.path, now=1000.0)

    def test_writing_a_credential_with_no_cluster_is_refused(self):
        entry = cached()
        del entry['apiurl']
        e = self.assertRaises(credentials.CredentialCacheException,
                              credentials.write_credentials, [entry],
                              path=self.path)
        self.assertIn('apiurl', str(e))
        self.assertFalse(os.path.exists(self.path))

    def test_selecting_a_credential_which_is_not_cached_is_refused(self):
        self.assertRaises(
            credentials.CredentialCacheException,
            credentials.write_credentials, [cached()],
            current={'apiurl': CLUSTER, 'namespace': 'ops'}, path=self.path)

    # Deleting the lot.
    def test_delete_removes_the_file_and_counts_what_went(self):
        credentials.store_credential_set(
            CLUSTER,
            [minted(expiry=2000.0),
             minted(namespace='ops', key_name='corporate-bbbb',
                    key=OTHER_FAKE_KEY, expiry=2000.0)],
            path=self.path, now=1000.0)

        self.assertEqual(2, credentials.delete_credentials(path=self.path))
        self.assertFalse(os.path.exists(self.path))
        self.assertIsNone(credentials.read_credentials(path=self.path))

    def test_delete_removes_a_file_this_module_would_not_read(self):
        # A cache which cannot be read is the one most worth removing,
        # so an unsafe mode does not stop a logout. The count is not
        # knowable, and says so rather than claiming zero.
        self.write_raw(json.dumps({'version': 1, 'credentials': [cached()],
                                   'current': None}), mode=0o644)
        self.assertIsNone(credentials.delete_credentials(path=self.path))
        self.assertFalse(os.path.exists(self.path))

    def test_delete_removes_a_corrupt_file(self):
        self.write_raw('{truncated')
        self.assertIsNone(credentials.delete_credentials(path=self.path))
        self.assertFalse(os.path.exists(self.path))

    def _plant_temporary(self, key=OTHER_FAKE_KEY):
        """A write temporary of the kind a killed process leaves behind."""
        stale = os.path.join(
            self.directory,
            '%sabcd1234%s' % (credentials.TEMPORARY_PREFIX,
                              credentials.TEMPORARY_SUFFIX))
        os.makedirs(self.directory, mode=0o700, exist_ok=True)
        with open(stale, 'w') as f:
            json.dump({'version': 1, 'credentials': [cached(key=key)],
                       'current': None}, f)
        return stale

    def test_delete_takes_a_stale_write_temporary_with_it(self):
        # _write_atomically() unlinks its temporary in a finally, which a
        # process killed between mkstemp() and os.replace() never runs.
        # That file holds the whole credential set, so a logout which left
        # it behind would leave a key the cluster still honours on disk
        # after the person asked for it to be discarded.
        credentials.write_credentials([cached()], path=self.path)
        stale = self._plant_temporary()

        self.assertEqual(1, credentials.delete_credentials(path=self.path))

        self.assertFalse(os.path.exists(self.path))
        self.assertFalse(os.path.exists(stale))

    def test_delete_sweeps_a_temporary_with_no_cache_beside_it(self):
        # What a process killed during its very first write leaves: a
        # temporary and no credentials.json at all. The count is still
        # zero, because no credential the person knew about went -- but
        # the secret has to go.
        stale = self._plant_temporary()

        self.assertEqual(0, credentials.delete_credentials(path=self.path))

        self.assertFalse(os.path.exists(stale))

    def test_delete_leaves_other_files_in_the_directory_alone(self):
        keep = os.path.join(self.directory, 'something-else.json')
        os.makedirs(self.directory, mode=0o700, exist_ok=True)
        with open(keep, 'w') as f:
            f.write('{}')
        credentials.write_credentials([cached()], path=self.path)

        credentials.delete_credentials(path=self.path)

        self.assertTrue(os.path.exists(keep))

    def test_logout_removes_a_temporary_the_write_path_itself_named(self):
        # The planted-file tests above take the name from the module's own
        # constant, so they cannot notice the write and the sweep drifting
        # apart: move the constant and both halves move with it. This one
        # names nothing. It leaves behind a temporary which
        # _write_atomically() named, by failing the write and suppressing
        # the cleanup unlink the way a killed process would, and then asks
        # a logout to find it.
        credentials.write_credentials([cached()], path=self.path)

        with mock.patch('shakenfist_client.credentials.json.dump',
                        side_effect=OSError(28, 'No space left on device')):
            with mock.patch('shakenfist_client.credentials.os.unlink'):
                self.assertRaises(
                    credentials.CredentialCacheException,
                    credentials.write_credentials,
                    [cached(key=OTHER_FAKE_KEY)], path=self.path)

        leftover = [name for name in os.listdir(self.directory)
                    if name != 'credentials.json']
        self.assertEqual(1, len(leftover), leftover)

        credentials.delete_credentials(path=self.path)

        self.assertEqual([], os.listdir(self.directory))
