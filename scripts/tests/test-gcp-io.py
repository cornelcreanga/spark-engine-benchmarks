#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import unittest

spec=importlib.util.spec_from_file_location('gcp_io',Path(__file__).resolve().parents[1]/'monitoring/collect-gcp-io.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)

class GcsCounters(unittest.TestCase):
    def test_partial_periods_and_cancelled_range_bytes_are_preserved(self):
        series=[dict(metric=dict(labels=dict(method='ReadObject',response_code='CANCELLED')),points=[
            dict(interval=dict(startTime='2026-12-01T10:00:00Z',endTime='2026-12-01T10:01:00Z'),value=dict(int64Value='100')),
            dict(interval=dict(startTime='2026-12-01T10:01:00Z',endTime='2026-12-01T10:02:00Z'),value=dict(int64Value='200')),
            dict(interval=dict(startTime='2026-12-01T10:02:00Z',endTime='2026-12-01T10:03:00Z'),value=dict(int64Value='300'))])]
        x=m.aggregate(series,m.instant('2026-12-01T10:00:30Z'),m.instant('2026-12-01T10:02:30Z'))['ReadObject']
        self.assertEqual(x['total'],600);self.assertEqual(x['fullyContained'],200)
        self.assertEqual(x['byResponseCode']['CANCELLED'],600)
        self.assertEqual(m.aggregate([],m.instant('2026-12-01T10:00:00Z'),m.instant('2026-12-01T10:03:00Z')),{})

if __name__=='__main__':unittest.main()
