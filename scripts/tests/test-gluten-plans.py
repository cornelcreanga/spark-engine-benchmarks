#!/usr/bin/env python3
"""Offline evidence-gate tests; no AWS, containers or Spark jobs."""
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('gluten_plans', Path(__file__).resolve().parents[2] / "scripts/checks/check-gluten-plans.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class GlutenPlans(unittest.TestCase):
    def test_ordinary_spark_or_operator_mentions_do_not_prove_native_execution(self):
        plan = dict(description='Rewriting 2 files', planDescription='(1) BatchScan\n(2) Exchange\n(3) Sort\n(4) AppendData\nArguments: IcebergScanTransformer unsupported; WriteFilesTransformer disabled')
        report = module.analyze([plan], list(module.OPERATORS))
        self.assertEqual(report['status'], 'mixed-or-unverified')
        self.assertTrue(all(value == 0 for value in report['operatorCoverage'].values()))

    def test_every_rewrite_must_cover_required_operators(self):
        native = dict(description='Rewriting 2 files', planDescription='(1) IcebergScanTransformer\n(2) ColumnarExchange\n(3) SortTransformer\n(4) WriteFilesTransformer')
        fallback = dict(description='Rewriting 3 files', planDescription='(1) BatchScan\n(2) ColumnarExchange\n(3) SortTransformer\n(4) AppendData')
        self.assertEqual(module.analyze([native], list(module.OPERATORS))['status'], 'required-operators-observed')
        self.assertEqual(module.analyze([native, fallback], list(module.OPERATORS))['status'], 'mixed-or-unverified')
        self.assertEqual(module.analyze([native, fallback], ['shuffle'])['status'], 'required-operators-observed')

    def test_metadata_only_and_empty_capture_fail_closed(self):
        self.assertEqual(module.analyze([], ['shuffle'])['status'], 'mixed-or-unverified')
        plan = dict(description='Metadata query', planDescription='(1) ColumnarExchange')
        self.assertEqual(module.analyze([plan], ['shuffle'])['rewritePlans'], 0)


if __name__ == '__main__':
    unittest.main()
