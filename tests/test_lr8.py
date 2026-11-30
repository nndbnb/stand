"""Regressions that would invalidate the lab measurements or replay proof."""
import json
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "jobs"))
import lr8
import lr8_experiment


class StreamingLab(unittest.TestCase):
    def test_watermark_discovers_operator_scoped_subtask_metrics(self):
        watermark = 1792478100000
        visited = []
        def api(path):
            visited.append(path)
            if path == '/jobs/job':
                return {'state': 'RUNNING', 'vertices': [{'id': 'v', 'parallelism': 2}]}
            if '?' not in path:
                return [{'id': 'Source: Kafka.currentOutputWatermark'},
                        {'id': 'Window.currentInputWatermark'}]
            selected = parse_qs(urlsplit(path).query)['get'][0]
            self.assertIn('Source: Kafka.currentOutputWatermark', selected)
            if '/subtasks/1/' in path:
                return [{'id': 'Window.currentInputWatermark', 'value': str(-2**63)}]
            return [{'id': 'Window.currentInputWatermark', 'value': str(watermark)},
                    {'id': 'Source: Kafka.currentOutputWatermark', 'value': str(watermark + 1000)}]
        with patch.object(lr8, 'api', side_effect=api):
            self.assertEqual(lr8_experiment.watermark('job'), watermark)
        self.assertTrue(any('/subtasks/1/metrics?' in path for path in visited))

    def test_watermark_reports_terminal_job_instead_of_waiting(self):
        with patch.object(lr8, 'api', side_effect=[{'state': 'FAILED'}, {'root-exception': 'source failed'}]):
            with self.assertRaisesRegex(RuntimeError, 'source failed'):
                lr8_experiment.watermark('job')

    def test_late_resume_does_not_resend_seed_events(self):
        case = {'name': 'late_test', 'base': '2026-10-20T06:00:00+00:00',
                'config': {'table': 'events_rt_late_test', 'topic': 'topic',
                           'window_seconds': 60, 'watermark_seconds': 21},
                'sample': {'SECID': 'SBER', 'QTY': 2}}
        rows = [{'start': '2026-10-20 06:00:00', 'end': '2026-10-20 06:01:00',
                 'SECID': 'SBER', 'events': 1, 'entities': 1, 'qty_sum': 2}]
        observed = int(datetime(2026, 10, 20, 6, 1, 2, tzinfo=timezone.utc).timestamp() * 1000)
        with patch.object(lr8, 'read', side_effect=lambda key: case if key == 'late_case' else {'job_id': 'job'}), \
             patch.object(lr8, 'table_rows', return_value=rows), patch.object(lr8, 'save', side_effect=lambda n,v: v), \
             patch.object(lr8, 'update_notes'), patch.object(lr8, 'cancel'), \
             patch.object(lr8_experiment, 'watermark', return_value=observed), \
             patch.object(lr8_experiment, 'wait_checkpoint'), \
             patch.object(lr8_experiment, 'wait_consumed', return_value={}), \
             patch.object(lr8_experiment, 'setup') as setup, patch.object(lr8_experiment, 'push') as push:
            result = lr8_experiment.late(date(2026, 10, 20), resume=True)
        setup.assert_not_called()
        push.assert_called_once()
        self.assertEqual(len(push.call_args.args[1]), 1)
        self.assertTrue(result['late_ignored'])

    def test_catalog_ddl_uses_quoted_literals_in_settings(self):
        env = {'CATALOG_URI': 'http://catalog:8181/catalog', 'S3_ACCESS_KEY': 'key',
               'S3_SECRET_KEY': "secret'with\\slashes", 'S3_ENDPOINT': 'http://s3:9000',
               'S3_BUCKET': 'lake', 'CATALOG_WAREHOUSE': "student's warehouse"}
        with patch.object(lr8, 'environment', return_value=env), patch.object(lr8.lr5, 'Warehouse') as client:
            lr8.warehouse()
            sql = client.return_value.query.call_args.args[0]
        self.assertNotIn('{endpoint:String}', sql)
        self.assertNotIn('{warehouse:String}', sql)
        self.assertIn("storage_endpoint='http://s3:9000/lake'", sql)
        self.assertIn("warehouse='student''s warehouse'", sql)
        self.assertIn(lr8.lr5.quote(env['S3_SECRET_KEY']), sql)

    def test_hourly_distinct_is_not_summed(self):
        rows = [dict(start="2026-10-20 06:00:00", end="2026-10-20 06:01:00", SECID="SBER",
                     events=3, entities=1, qty_sum=12),
                dict(start="2026-10-20 06:01:00", end="2026-10-20 06:02:00", SECID="SBER",
                     events=4, entities=1, qty_sum=20),
                dict(start="2026-10-21 06:01:00", end="2026-10-21 06:02:00", SECID="SBER",
                     events=100, entities=1, qty_sum=100)]
        self.assertEqual(lr8.hourly(rows, date(2026, 10, 20)), {("2026-10-20 06", "SBER"): [7, 1, 32]})
        lr8.assert_unique(rows)
        with self.assertRaisesRegex(ValueError, "повторяются"):
            lr8.assert_unique(rows + rows[:1])

    def test_policy_uses_observed_tail_without_silent_cap(self):
        small = lr8.choose_policy(8.1, 10)
        large = lr8.choose_policy(7200, 10)
        self.assertEqual(small["watermark_seconds"], 19)
        self.assertEqual(large["watermark_seconds"], 7210)
        self.assertEqual(3600 % small["window_seconds"], 0)

    def test_utc_receive_time(self):
        self.assertEqual(lr8.stamp("2026-10-20T03:01:00+03:00"),
                         datetime(2026, 10, 20, 0, 1, tzinfo=timezone.utc))
        with self.assertRaises(ValueError):
            lr8.stamp("2026-10-20T03:01:00")

    def test_latency_measures_real_rows_and_reports_bad_timestamps(self):
        try:
            import duckdb
        except ImportError:
            self.skipTest("Install requirements-lr8.txt")
        rows = [dict(event_time=f"2026-10-20T06:00:0{i}+00:00", received_at="2026-10-20T06:00:10Z")
                for i in (1, 3, 5)]
        rows += [dict(event_time="2026-10-20T07:00:00Z", received_at="2026-10-20T06:00:00Z"),
                 dict(event_time="bad", received_at="2026-10-20T06:00:00Z")]
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(lr8, "OUT", Path(folder)), patch.object(lr8, "raw_events", return_value=iter(rows)), \
                 patch.object(lr8, "environment", return_value={}), patch.object(lr8, "update_notes"):
                result = lr8.latency(date(2026, 10, 20))
            self.assertEqual(result["valid"], 4)
            self.assertEqual(result["negative"], 1)
            self.assertEqual(result["invalid"], 1)
            self.assertEqual(result["p50_seconds"], 6)
            self.assertAlmostEqual(result["p99_seconds"], 8.94)
            self.assertEqual(result["min_seconds"], -3600)

    def test_start_refuses_to_replay_into_existing_sink(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            (path / "live.json").write_text(json.dumps({"job_id": "a" * 32, "config": {}}))
            with patch.object(lr8, "OUT", path), patch.object(lr8, "api", return_value={"jobs": []}):
                with self.assertRaisesRegex(ValueError, "recover"):
                    lr8.start()

    def test_recovery_keeps_original_window_and_sql(self):
        env = {k: 'test-value' for k in ('CATALOG_URI', 'CATALOG_WAREHOUSE', 'S3_ENDPOINT',
               'S3_ACCESS_KEY', 'S3_SECRET_KEY', 'S3_REGION', 'BROKER_BOOTSTRAP', 'REGISTRY_URL')}
        config = dict(name='lr8_live', table='events_rt', topic='moex.tqbr.events',
                      window_seconds=60, watermark_seconds=19)
        checkpoint = 'file:/opt/flink/state/checkpoints/' + 'a' * 32 + '/chk-4'
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'jobs').mkdir()
            (root / 'jobs/stream.sql').write_text((lr8.ROOT / 'jobs/stream.sql').read_text())
            metadata = root / 'data/stream/flink/checkpoints' / ('a' * 32) / 'chk-4/_metadata'
            metadata.parent.mkdir(parents=True)
            metadata.write_text('checkpoint')
            with patch.object(lr8, 'ROOT', root), \
                 patch.object(lr8, 'OUT', root / 'state'), patch.object(lr8, 'environment', return_value=env), \
                 patch.object(lr8, 'api', side_effect=lambda p: {'jobs': []} if p.endswith('/overview') else {'state': 'RUNNING'}), \
                 patch.object(lr8, 'compose', return_value='Job ID: ' + 'b' * 32):
                lr8.start(config=config)
                restored = lr8.start(checkpoint=checkpoint)
                self.assertEqual(restored['config'], config)
                sql = (root / 'state/live.sql').read_text()
                self.assertIn("execution.state-recovery.path' = '" + checkpoint, sql)
                self.assertIn("INTERVAL '19' SECOND", sql)
                self.assertIn('event_time TIMESTAMP(3)', sql)
                self.assertIn('COUNT(DISTINCT SECID)', sql)
                self.assertNotIn('COUNT(DISTINCT BOARDID, SECID)', sql)
                self.assertNotIn('TIMESTAMP_LTZ', sql)


if __name__ == "__main__":
    unittest.main()
