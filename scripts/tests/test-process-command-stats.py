#!/usr/bin/env python3
import gzip
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('command_stats', ROOT / 'scripts/data/optc/process-command-stats.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ProcessCommandStatsTest(unittest.TestCase):
    def test_deduplication_missing_empty_and_utf8(self):
        def event(ident, command, host='h1', action='CREATE'):
            return dict(hostname=host, objectID=ident, object='PROCESS', action=action,
                        properties=dict(image_path='C:\\Windows\\CMD.EXE', command_line=command))
        rows = [event('a', 'é'), event('a', 'é'), event('a', '', 'h2'),
                event('b', None), event('c', 'ignored', action='TERMINATE')]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'sample.json.gz'
            with gzip.open(path, 'wt') as output:
                for row in rows:
                    output.write(json.dumps(row) + '\n')
            result = module.summarize([path])
        self.assertEqual(result['totalProcessCreates'], 3)
        executable = result['executables'][0]
        self.assertEqual(executable['name'], 'cmd.exe')
        self.assertEqual(executable['missingCommandLines'], 1)
        self.assertEqual(executable['emptyCommandLines'], 1)
        self.assertEqual(executable['lengthHistogram'], [(0, 1), (2, 1)])
        self.assertEqual(executable['meanBytes'], 1)
        self.assertEqual(executable['share'], 1)


if __name__ == '__main__':
    unittest.main()
