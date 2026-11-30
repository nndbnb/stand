"""Recovery must not attach to a failed attempt or overwrite state for a missing checkpoint."""
import hashlib
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'jobs'))
import lr8


class RecoverSubmission(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / 'jobs').mkdir()
        (self.root / 'jobs/stream.sql').write_text('sql')
        self.out = self.root / 'data/lr8'
        self.out.mkdir(parents=True)
        self.addCleanup(patch.stopall)
        patch.object(lr8, 'ROOT', self.root).start()
        patch.object(lr8, 'OUT', self.out).start()
        self.render = patch.object(lr8, 'render', return_value='SQL').start()
        self.compose = patch.object(lr8, 'compose', return_value='Job ID: ' + 'b' * 32).start()
        self.cp = 'file:/opt/flink/state/checkpoints/' + 'a' * 32 + '/chk-35'
        metadata = self.root / 'data/stream/flink/checkpoints' / ('a' * 32) / 'chk-35/_metadata'
        metadata.parent.mkdir(parents=True)
        metadata.write_text('metadata')
        self.state = {'phase': 'submitting', 'config': {'name': 'lr8_live'},
            'checkpoint': self.cp.replace('35', '5'),
            'submitted_utc': datetime.now(timezone.utc).isoformat(),
            'template_sha256': hashlib.sha256(b'sql').hexdigest()}
        lr8.save('live', self.state)

    def job(self, state):
        return {'name': 'lr8_live', 'jid': 'c' * 32,
                'start-time': int(lr8.stamp(self.state['submitted_utc']).timestamp() * 1000), 'state': state}

    def test_failed_previous_submission_is_not_attached(self):
        with patch.object(lr8, 'api', side_effect=[{'jobs': [self.job('FAILED')]}, {'state': 'RUNNING'}]):
            result = lr8.start('live', checkpoint=self.cp)
        self.assertEqual(result['checkpoint'], self.cp)
        self.assertEqual(result['job_id'], 'b' * 32)
        self.assertNotIn('attached_to_existing_submission', result)
        self.compose.assert_called_once()

    def test_active_submission_with_other_checkpoint_is_not_called_success(self):
        with patch.object(lr8, 'api', return_value={'jobs': [self.job('RESTARTING')]}):
            with self.assertRaisesRegex(ValueError, 'другим checkpoint'):
                lr8.start('live', checkpoint=self.cp)
        self.compose.assert_not_called()
        self.assertEqual(lr8.read('live'), self.state)

    def test_active_submission_with_same_checkpoint_is_attached_once(self):
        self.state['checkpoint'] = self.cp
        lr8.save('live', self.state)
        with patch.object(lr8, 'api', return_value={'jobs': [self.job('RUNNING')]}):
            result = lr8.start('live', checkpoint=self.cp)
        self.assertTrue(result['attached_to_existing_submission'])
        self.compose.assert_not_called()

    def test_missing_checkpoint_does_not_overwrite_saved_plan(self):
        with patch.object(lr8, 'api', return_value={'jobs': []}):
            with self.assertRaisesRegex(ValueError, 'отсутствует на диске'):
                lr8.start('live', checkpoint=self.cp.replace('35', '5'))
        self.assertEqual(lr8.read('live'), self.state)
        self.compose.assert_not_called()

    def test_immediately_failed_new_job_is_reported_as_failure(self):
        with patch.object(lr8, 'api', side_effect=[{'jobs': []}, {'state': 'FAILED'},
                                                 {'root-exception': 'state file missing'}]):
            with self.assertRaisesRegex(RuntimeError, 'state file missing'):
                lr8.start('live', checkpoint=self.cp)
        self.assertEqual(lr8.read('live')['phase'], 'failed')
        self.assertEqual(lr8.read('live')['checkpoint'], self.cp)


if __name__ == '__main__':
    unittest.main()
