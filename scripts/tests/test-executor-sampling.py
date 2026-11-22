#!/usr/bin/env python3
"""Offline tests: executor selection, artifact retention and bounded optional sampling."""
import importlib.util
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('sampling', Path(__file__).resolve().parents[2] / "scripts/monitoring/sample-executors.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def pod(name='executor-1', node='node-1', role='executor', phase='Running'):
    return dict(metadata=dict(name=name, labels={'spark-role': role, 'spark-exec-id': '1'}),
                spec=dict(nodeName=node, containers=[dict(name='spark-kubernetes-executor')]),
                status=dict(phase=phase))


class SamplingTest(unittest.TestCase):
    def sampler(self, folder):
        # Exercise sampling actions without creating a worker or contacting Kubernetes.
        s = m.Sampler.__new__(m.Sampler)
        s.directory = Path(folder)
        s.lock = threading.Lock()
        s.errors = s.dumps = s.profiles = 0
        s.windows = {}
        s.active = {}
        s.next_window = {}
        s.wall_seconds = 60
        s.wall_period = 120
        s.deadline = None
        s.namespace = 'spark-bench'
        s.application_ids = {}
        s.stage_snapshots = s.stage_unavailable = 0
        return s

    def test_only_running_executors_with_a_node(self):
        pods = [pod(), pod('driver', role='driver'), pod('pending', phase='Pending'),
                pod('old', phase='Succeeded'), pod('unscheduled', node=None)]
        self.assertEqual([p['metadata']['name'] for p in m.running_executors({str(i): p for i, p in enumerate(pods)})], ['executor-1'])

    def test_raw_recording_survives_cleanup_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            s = self.sampler(folder)
            def fake_exec(pod, command, output=None):
                if output:
                    Path(output).write_bytes(b'FLR\x00' + bytes(100))
                else:
                    raise RuntimeError('cleanup unavailable')
            s.exec = fake_exec
            s.finish_profile(dict(pod=pod(), remote='/tmp/profile', stem='sample', startedAt='UTC'))
            self.assertTrue((Path(folder)/'sample.jfr').exists())
            self.assertEqual(s.profiles, 1)
            self.assertEqual(s.errors, 1)
            s.write_summary()
            summary = json.loads((Path(folder)/'summary.json').read_text())
            self.assertEqual(summary['status'], 'partial')

    def test_failed_dump_reports_error_instead_of_success(self):
        with tempfile.TemporaryDirectory() as folder:
            s = self.sampler(folder)
            s.exec = lambda *args: (_ for _ in ()).throw(RuntimeError('JDK unavailable'))
            s.dump(pod())
            self.assertEqual(s.dumps, 0)
            self.assertEqual(s.errors, 1)

    def test_profile_command_is_wall_clock_with_native_unwinding(self):
        with tempfile.TemporaryDirectory() as folder:
            s = self.sampler(folder)
            commands = []
            s.exec = lambda pod, command: commands.append(command)
            s.start_profile(pod())
            self.assertIn('start -e wall -t -i 50ms --cstack dwarf --timeout 60', commands[0])
            self.assertEqual(s.windows, {'node-1': 1})
            self.assertEqual(set(s.active), {'node-1'})

    def test_invalid_intervals_rejected_before_worker_starts(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(ValueError):
                m.Sampler(folder, [], 'ns', wall_seconds=60, wall_period=30)

    def test_stage_timeline_discovers_once_and_saves_bounded_fields(self):
        with tempfile.TemporaryDirectory() as folder:
            s = self.sampler(folder)
            paths = []
            def api(path):
                paths.append(path)
                if path.endswith('/applications'):
                    return [dict(id='spark-123', attempts=[dict(user='private-user')])]
                return [dict(stageId=0, attemptId=0, name='scan ' + 'x'*500,
                             status='ACTIVE', numActiveTasks=70, inputBytes=123,
                             submissionTime='2026-11-18T00:00:00Z', completionTime=None,
                             details='not retained', tasks=dict(private='not retained'))]
            s.api = api
            driver = pod('job-driver', role='driver')
            s.offer({'driver': driver, 'executor': pod()})
            self.assertEqual(set(s.drivers), {'job-driver'})
            self.assertEqual(set(s.pods), {'executor-1'})
            s.collect_stages(driver)
            s.collect_stages(driver)
            self.assertEqual(len(paths), 3)
            self.assertTrue(paths[0].endswith('job-driver:4040/proxy/api/v1/applications'))
            self.assertTrue(paths[1].endswith('/spark-123/stages?status=active&details=false'))
            records = [json.loads(line) for line in (Path(folder)/'stage-timeline.jsonl').read_text().splitlines()]
            self.assertEqual(records[0]['sparkApplicationId'], 'spark-123')
            self.assertEqual(records[0]['stages'][0]['stageId'], 0)
            self.assertEqual(records[0]['stages'][0]['attemptId'], 0)
            self.assertEqual(len(records[0]['stages'][0]['name']), 256)
            self.assertNotIn('not retained', json.dumps(records))
            self.assertNotIn('private-user', json.dumps(records))
            self.assertEqual(s.stage_snapshots, 2)

    def test_stage_ui_not_ready_is_explicit_unavailability(self):
        with tempfile.TemporaryDirectory() as folder:
            s = self.sampler(folder)
            s.api = lambda path: []
            s.collect_stages(pod('job-driver', role='driver'))
            r = json.loads((Path(folder)/'stage-timeline.jsonl').read_text())
            self.assertEqual(r['status'], 'unavailable')
            self.assertIn('no application yet', r['error'])
            self.assertNotIn('stages', r)
            s.write_summary()
            r = json.loads((Path(folder)/'summary.json').read_text())
            self.assertEqual(r['stageTimelineStatus'], 'unavailable')
            self.assertEqual(r['stageUnavailableSnapshots'], 1)
            self.assertEqual(r['errors'], 0)


if __name__ == '__main__':
    unittest.main()
