#!/usr/bin/env python3
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('select_summary', ROOT / 'scripts/results/summarize-select.py')
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


class Summary(unittest.TestCase):
    def test_warmups_excluded_and_new_run_replaces_old(self):
        metrics = dict.fromkeys(['executorCpuNs','executorRunMs','jvmGcMs','shuffleReadBytes',
                                 'shuffleWriteBytes','inputBytes','memoryBytesSpilled','diskBytesSpilled',
                                 'taskAttempts','maxTaskPeakExecutionMemoryBytes'], 0)
        metrics['executorCpuNs'] = 2_000_000_000
        with tempfile.TemporaryDirectory() as temp:
            paths = []
            for idx, values in enumerate([[2,4], [6,8]]):
                path = Path(temp) / str(idx)
                path.mkdir()
                (path / 'status.json').write_text('{"status":"success"}')
                records = [dict(query='Q01', table='map', repetition=0, warmup=True,
                                status='success', wallSeconds=999, taskMetrics=metrics)]
                records += [dict(query='Q01', table='map', repetition=i+1, warmup=False,
                                 status='success', wallSeconds=v, taskMetrics=metrics) for i,v in enumerate(values)]
                (path / 'executions.jsonl').write_text('\n'.join(map(json.dumps,records)))
                paths.append(path)
            result = mod.summarize(paths)
            self.assertEqual(len(result), 1)
            self.assertEqual(result[0]['medianSeconds'], 7)
            self.assertEqual(result[0]['repetitions'], 2)
            self.assertEqual(result[0]['mean_executorCpuSeconds'], 2)

    def test_failed_run_is_not_reported_as_valid(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            (path / 'executions.jsonl').write_text('{}\n')
            (path / 'status.json').write_text('{"status":"failed"}')
            with self.assertRaises(ValueError):
                mod.summarize([path])


if __name__ == '__main__':
    unittest.main()
