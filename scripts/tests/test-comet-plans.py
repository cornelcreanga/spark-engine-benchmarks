#!/usr/bin/env python3
import importlib.util
import unittest
spec=importlib.util.spec_from_file_location('gate','scripts/checks/check-comet-plans.py');gate=importlib.util.module_from_spec(spec);spec.loader.exec_module(gate)
class NativeCoverage(unittest.TestCase):
    def test_all_operators(self):
        p=[dict(description='save at SparkShufflingFileRewriteRunner.java:146',planDescription='CometIcebergNativeScan CometExchange CometSort CometIcebergWrite')]
        self.assertTrue(gate.check(p)['nativeCoverageVerified'])
    def test_fallback_rejected(self):
        p=[dict(description='save at SparkShufflingFileRewriteRunner.java:146',planDescription='BatchScan Exchange Sort AppendData')]
        self.assertFalse(gate.check(p)['nativeCoverageVerified'])
    def test_iceberg_split_writer_fallback_is_counted(self):
        plans=[dict(description='Rewriting 8 files (SORT, file group 1/80)',
                    planDescription='IcebergCommit IcebergWrite CometColumnarToRow CometSort CometExchange CometIcebergNativeScan')]
        report=gate.check(plans)
        self.assertEqual(report['rewritePlans'],1)
        self.assertEqual(report['operators']['CometSort'],1)
        self.assertEqual(report['operators']['CometIcebergWrite'],0)
        self.assertFalse(report['nativeCoverageVerified'])
    def test_partial_and_empty_rejected(self):
        p=[dict(planDescription='CometIcebergNativeScan CometExchange CometIcebergWrite')]
        self.assertFalse(gate.check(p)['nativeCoverageVerified'])
        self.assertFalse(gate.check([])['nativeCoverageVerified'])
if __name__=='__main__':unittest.main()
