#!/usr/bin/env python3
"""Final AQE fallback must supersede optimistic initial native plans."""
import importlib.util
from pathlib import Path
import unittest
p=Path(__file__).resolve().parents[1]/'results/summarize-select-plans.py'
s=importlib.util.spec_from_file_location('plans',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)

class Plans(unittest.TestCase):
    def test_final_fallback_replaces_initial_native(self):
        node=lambda name:dict(nodeName=name,children=[],metrics=[])
        result=m.audit([
            dict(Event='SparkListenerSQLExecutionStart',executionId=1,jobGroupId='Q09-variant-1',sparkPlanInfo=node('CometIcebergNativeScan')),
            dict(Event='SparkListenerSQLAdaptiveExecutionUpdate',executionId=1,sparkPlanInfo=node('BatchScan'),physicalPlanDescription='== Final Plan =='),
            dict(Event='SparkListenerSQLExecutionEnd',executionId=1)])
        self.assertEqual(result[0]['operators'],{'BatchScan':1})
        self.assertFalse(result[0]['nativeScanExecuted'])
        self.assertTrue(result[0]['finalAdaptivePlan'])

    def test_native_scan_requires_observed_output_counter(self):
        event=dict(Event='SparkListenerSQLExecutionStart',executionId=5,jobGroupId='Q01-map-2',sparkPlanInfo=dict(nodeName='CometIcebergNativeScan',children=[],metrics=[dict(name='number of output rows',metricType='sum',accumulatorId=42)]))
        self.assertFalse(m.audit([event])[0]['nativeScanExecuted'])
        result=m.audit([event,dict(Event='SparkListenerStageCompleted',**{'Stage Info':{'Accumulables':[{'ID':42,'Value':'123'}]}})])
        self.assertTrue(result[0]['nativeScanExecuted'])
        self.assertEqual(result[0]['nativeScanOutputRows'],[123])

if __name__=='__main__':unittest.main()
