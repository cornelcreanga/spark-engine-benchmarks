#!/usr/bin/env python3
"""Exercise metric requests offline; no AWS calls or resources."""
import json
from pathlib import Path
import runpy
import sys
import tempfile
import unittest
from unittest.mock import patch


class MetricRequests(unittest.TestCase):
    def test_s3_dimensions_latency_and_missing_data(self):
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder)
            def fake(command, **kwargs):
                if command[0] == 'kubectl':
                    return json.dumps(dict(items=[dict(spec=dict(providerID='aws:///az/i-test'))]))
                if 'describe-instances' in command:
                    return json.dumps(dict(Reservations=[dict(Instances=[dict(BlockDeviceMappings=[])])]))
                if 'get-metric-data' in command:
                    request = json.loads((out/'request.json').read_text())
                    results = [dict(Id=q['Id'], Label=q['Label'], StatusCode='Complete', Values=[])
                               for q in request['MetricDataQueries']]
                    return json.dumps(dict(MetricDataResults=results))
                raise AssertionError(command)
            argv = ['collect-aws-io.py','--context','test','--region','eu-central-1',
                    '--start','2026-11-16T00:00:20Z','--end','2026-11-16T00:01:10Z',
                    '--output',folder,'--s3-bucket','test-bucket']
            with patch.object(sys,'argv',argv), patch('subprocess.check_output',side_effect=fake):
                runpy.run_path('scripts/monitoring/collect-aws-io.py',run_name='__main__')
            request=json.loads((out/'request.json').read_text())
            self.assertEqual(request['StartTime'],'2026-11-16T00:00:00+00:00')
            self.assertEqual(request['EndTime'],'2026-11-16T00:02:00+00:00')
            queries=request['MetricDataQueries']
            s3=[q for q in queries if q['MetricStat']['Metric']['Namespace']=='AWS/S3']
            self.assertEqual(len(s3),19)
            for q in s3:
                dims={d['Name']:d['Value'] for d in q['MetricStat']['Metric']['Dimensions']}
                self.assertEqual(dims,dict(BucketName='test-bucket',FilterId='benchmark-warehouse'))
            self.assertTrue(any(q['MetricStat']['Stat']=='p99' for q in s3))
            summary=json.loads((out/'summary.json').read_text())
            self.assertTrue(all(s['maximum'] is None and s['total'] is None for s in summary['series']))


if __name__ == '__main__':
    unittest.main()
