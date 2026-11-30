import sys
import unittest
import tempfile
from unittest.mock import patch
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'jobs'))
import lr8_diagnose
from lr8_diagnose import analyze

DAY = date(2026, 10, 20)


def event(time, key='a', secid='SBER', **extra):
    return dict(event_time='2026-10-20T' + time + '+00:00', event_key=key,
                SECID=secid, source='moex', BOARDID='TQBR', QTY=5, **extra)


def window(time, events=1):
    return dict(start='2026-10-20 ' + time, end='2026-10-20 21:01:00',
                SECID='SBER', events=events, entities=1, qty_sum=events * 5)


class ReplayDiagnosis(unittest.TestCase):
    def test_diagnose_saves_report_and_creates_notes_marker(self):
        case = {'name': 'replay_test', 'config': {'table': 'events_rt_replay_test',
            'topic': 'topic', 'window_seconds': 60, 'watermark_seconds': 21}}
        replay = {'day': str(DAY), 'name': case['name'], 'table': case['config']['table'],
            'sent': 1, 'committed_offsets': [2], 'minimum_consumed': 2}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'NOTES.md').write_text('Existing notes')
            with patch.object(lr8_diagnose.lr8, 'ROOT', root), \
                 patch.object(lr8_diagnose.lr8, 'read', side_effect=[case, replay]), \
                 patch.object(lr8_diagnose.lr8, 'table_rows', return_value=[window('21:00:00')]), \
                 patch.object(lr8_diagnose.lr8, 'raw_events', side_effect=[[event('21:00:30')], []]), \
                 patch.object(lr8_diagnose.lr8, 'save') as save:
                result = lr8_diagnose.diagnose(DAY)
            self.assertTrue(result['replay_input_count_matches'])
            self.assertEqual(result['different_windows'], 0)
            save.assert_called_once()
            notes = (root / 'NOTES.md').read_text()
            self.assertIn('Existing notes', notes)
            self.assertIn('"different_windows": 0', notes)

    def test_exact_deficit_has_late_candidate_with_real_timestamp(self):
        result = analyze([event('21:00:30'), event('20:00:01', 'b')],
                         [window('21:00:00')], DAY, 60, 21)
        self.assertEqual(result['hours']['2026-10-20 20']['events_deficit'], 1)
        self.assertTrue(result['candidate_totals_match_all_deficits'])
        sample = result['differences'][0]['examples'][0]
        self.assertEqual(sample['event_key'], 'b')
        self.assertEqual(sample['behind_prior_max_seconds'], 3629)

    def test_out_of_order_event_in_open_window_is_not_late_candidate(self):
        result = analyze([event('20:00:50'), event('20:00:01', 'b')], [], DAY, 60, 21)
        self.assertEqual(result['differences'][0]['possible_late_events'], 0)
        self.assertFalse(result['candidate_totals_match_all_deficits'])

    def test_filtered_source_row_can_advance_watermark_before_filter(self):
        first = event('21:00:30')
        first['source'] = 'other'
        result = analyze([first, event('20:00:01', 'b')], [], DAY, 60, 21)
        self.assertEqual(result['filtered'], 1)
        self.assertTrue(result['candidate_totals_match_all_deficits'])

    def test_equal_results_and_repeated_key_are_reported_without_false_lateness(self):
        row = event('21:00:30')
        result = analyze([row, row], [window('21:00:00', 2)], DAY, 60, 21)
        self.assertEqual(result['different_windows'], 0)
        self.assertEqual(result['repeated_valid_keys'], 1)
        self.assertFalse(result['candidate_totals_match_all_deficits'])


if __name__ == '__main__':
    unittest.main()
