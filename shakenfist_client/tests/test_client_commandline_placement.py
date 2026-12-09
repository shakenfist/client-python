import json
from unittest import mock

import testtools
from click.testing import CliRunner

from shakenfist_client.apiclient import IncapableException
from shakenfist_client.commandline import placement as placement_cmd


NODE_A = '00000000-0000-4000-8000-000000000001'
NODE_B = '00000000-0000-4000-8000-000000000003'

FITS = {'fits': True}
FITS_ADMIN = {
    'fits': True,
    'shapes': [
        {'node': NODE_A, 'candidates': [NODE_A, NODE_B]},
        {'node': NODE_B, 'candidates': [NODE_B]},
    ],
}
REFUSED = {'fits': False, 'stage': 'cpus', 'shape': 2}

SHAPE = 'cpus=4,memory=8192,disk=200,count=3'
AFFINITY = '{"require_with_tag": ["database"]}'


class PlacementCheckCommandTestCase(testtools.TestCase):
    """Tests for ``sf-client placement check``."""

    def _invoke(self, args, answer=FITS, output='pretty', incapable=False):
        client = mock.MagicMock()
        client.check_placement.return_value = answer
        if incapable:
            client.check_placement.side_effect = IncapableException(
                'The API server version you are talking to does not '
                'support placement queries.')

        result = CliRunner().invoke(
            placement_cmd.placement, ['check'] + args,
            obj={'CLIENT': client, 'OUTPUT': output})
        return result, client

    def test_a_fitting_answer(self):
        result, client = self._invoke(['--shape', SHAPE])

        self.assertEqual(0, result.exit_code, result.output)
        client.check_placement.assert_called_once_with(
            [{'cpus': 4, 'memory': 8192, 'disk': 200, 'count': 3}])
        self.assertIn('fits', result.output)
        self.assertIn('True', result.output)
        self.assertNotIn('stage', result.output)

    def test_a_refusal_is_rendered_and_does_not_raise(self):
        result, _ = self._invoke(['--shape', SHAPE], answer=REFUSED)

        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('False', result.output)
        self.assertIn('stage', result.output)
        self.assertIn('cpus', result.output)
        self.assertIn('shape', result.output)
        self.assertIn('2', result.output)

    def test_an_admin_answer_shows_each_shape_and_its_candidates(self):
        result, _ = self._invoke(
            ['--shape', 'cpus=1,memory=1', '--shape', 'cpus=2,memory=2'],
            answer=FITS_ADMIN)

        self.assertEqual(0, result.exit_code, result.output)
        self.assertIn('candidates', result.output)
        self.assertIn(NODE_A + ' ' + NODE_B, result.output)

    def test_a_non_admin_answer_has_no_per_shape_section(self):
        result, _ = self._invoke(['--shape', SHAPE], answer=FITS)

        self.assertEqual(0, result.exit_code, result.output)
        self.assertNotIn('candidates', result.output)

    def test_affinity_reaches_the_shape_it_pairs_with(self):
        result, client = self._invoke([
            '--shape', 'cpus=1,memory=1', '--shape', 'cpus=2,memory=2',
            '--affinity', 'null', '--affinity', AFFINITY])

        self.assertEqual(0, result.exit_code, result.output)
        client.check_placement.assert_called_once_with([
            {'cpus': 1, 'memory': 1},
            {'cpus': 2, 'memory': 2, 'affinity': json.loads(AFFINITY)}])

    def test_malformed_affinity_json(self):
        result, client = self._invoke(
            ['--shape', SHAPE, '--affinity', '{nope'])

        self.assertEqual(2, result.exit_code)
        self.assertIn('not valid JSON', result.output)
        client.check_placement.assert_not_called()

    def test_affinity_which_is_not_an_object(self):
        result, client = self._invoke(
            ['--shape', SHAPE, '--affinity', '[1]'])

        self.assertEqual(2, result.exit_code)
        self.assertIn('JSON object', result.output)
        client.check_placement.assert_not_called()

    def test_affinity_count_mismatch_is_refused(self):
        result, client = self._invoke([
            '--shape', 'cpus=1,memory=1', '--shape', 'cpus=2,memory=2',
            '--affinity', AFFINITY])

        self.assertEqual(2, result.exit_code)
        self.assertIn('1 --affinity for 2 --shape', result.output)
        client.check_placement.assert_not_called()

    def test_a_shape_is_required(self):
        result, client = self._invoke([])

        self.assertEqual(2, result.exit_code)
        client.check_placement.assert_not_called()

    def test_a_bad_shape_is_refused_before_the_call(self):
        result, client = self._invoke(['--shape', 'bogus=1'])

        self.assertEqual(2, result.exit_code)
        client.check_placement.assert_not_called()

    def test_json_output(self):
        result, _ = self._invoke(
            ['--shape', SHAPE], answer=FITS_ADMIN, output='json')

        self.assertEqual(0, result.exit_code, result.output)
        self.assertEqual(FITS_ADMIN, json.loads(result.output))

    def test_simple_output(self):
        result, _ = self._invoke(
            ['--shape', SHAPE], answer=FITS_ADMIN, output='simple')

        self.assertEqual(0, result.exit_code, result.output)
        lines = result.output.splitlines()
        self.assertEqual(['item,value', 'fits,True',
                          'shape,node,candidates',
                          '0,%s,%s %s' % (NODE_A, NODE_A, NODE_B),
                          '1,%s,%s' % (NODE_B, NODE_B)], lines)

    def test_simple_output_of_a_refusal(self):
        result, _ = self._invoke(
            ['--shape', SHAPE], answer=REFUSED, output='simple')

        self.assertEqual(['item,value', 'fits,False', 'stage,cpus',
                          'shape,2'], result.output.splitlines())

    def test_incapable_server_exits_one_without_a_traceback(self):
        result, _ = self._invoke(['--shape', SHAPE], incapable=True)

        self.assertEqual(1, result.exit_code)
        self.assertIn('does not support placement queries', result.output)
        self.assertIsInstance(result.exception, SystemExit)
