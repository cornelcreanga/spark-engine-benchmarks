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
            dict(Event='SparkListenerSQLExecutionStart',executionId=1,jobGroupId='Q06-variant-1',sparkPlanInfo=node('CometIcebergNativeScan')),
            dict(Event='SparkListenerSQLAdaptiveExecutionUpdate',executionId=1,sparkPlanInfo=node('BatchScan'),physicalPlanDescription='== Final Plan =='),
            dict(Event='SparkListenerSQLExecutionEnd',executionId=1)])
        self.assertEqual(result[0]['operators'],{'BatchScan':1})
        self.assertFalse(result[0]['nativeScanExecuted'])
        self.assertTrue(result[0]['finalAdaptivePlan'])

    def test_native_scan_requires_observed_runtime_counter(self):
        event=dict(Event='SparkListenerSQLExecutionStart',executionId=5,jobGroupId='Q01-map-2',sparkPlanInfo=dict(nodeName='CometIcebergNativeScan',children=[],metrics=[dict(name='number of output rows',metricType='sum',accumulatorId=42)]))
        self.assertFalse(m.audit([event])[0]['nativeScanExecuted'])
        result=m.audit([event,dict(Event='SparkListenerStageCompleted',**{'Stage Info':{'Accumulables':[{'ID':42,'Value':'123'}]}})])
        self.assertTrue(result[0]['nativeScanExecuted'])
        self.assertEqual(result[0]['nativeScanOutputRows'],[123])

    def test_empty_scan_can_prove_execution_with_input_bytes(self):
        event=dict(Event='SparkListenerSQLExecutionStart',executionId=15,jobGroupId='Q15-map-1',
            sparkPlanInfo=dict(nodeName='CometIcebergNativeScan',children=[],metrics=[
                dict(name='number of output rows',metricType='sum',accumulatorId=1),
                dict(name='number of bytes scanned',metricType='size',accumulatorId=2)]))
        stage=dict(Event='SparkListenerStageCompleted',**{'Stage Info':{'Accumulables':[{'ID':1,'Value':'0'},{'ID':2,'Value':'4096'}]}})
        result=m.audit([event,stage])[0]
        self.assertTrue(result['nativeScanExecuted'])
        self.assertEqual(result['nativeScanOutputRows'],[0])
        self.assertEqual(result['nativeScanReadBytes'],[4096])
        stage['Stage Info']['Accumulables'][1]['Value']='0'
        self.assertFalse(m.audit([event,stage])[0]['nativeScanExecuted'])

if __name__=='__main__':unittest.main()
