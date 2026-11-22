#!/usr/bin/env python3
import importlib.util
import json
from pathlib import Path
import unittest
spec = importlib.util.spec_from_file_location('detailed', Path(__file__).resolve().parents[2] / "scripts/monitoring/monitor-detailed.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

class DetailedTest(unittest.TestCase):
    def test_counter_rates_and_cached_samples(self):
        c=m.Counters()
        metric='container_cpu_cfs_throttled_seconds_total{pod="exec",namespace="bench",id="uid1"}'
        pods={'exec':{'metadata':{'namespace':'bench'}}}
        self.assertNotIn('delta',c.observe('cadvisor','n',metric+' 5 100000',pods,100)[0])
        self.assertEqual(c.observe('cadvisor','n',metric+' 5 100000',pods,101),[])
        r=c.observe('cadvisor','n',metric+' 8 115000',pods,115)[0]
        self.assertEqual(r['delta'],3)
        self.assertEqual(r['ratePerSecond'],.2)
        self.assertTrue(c.observe('cadvisor','n',metric+' 1 130000',pods,130)[0]['gapOrReset'])
        self.assertTrue(c.observe('cadvisor','n',metric+' 10 200000',pods,200)[0]['gapOrReset'])
        self.assertEqual(next(iter(c.summary.values()))['counterDelta'],3)

    def test_scope_and_new_container_identity(self):
        c=m.Counters();pods={'exec':{'metadata':{'namespace':'bench'}}}
        self.assertEqual(c.observe('cadvisor','n','container_cpu_cfs_periods_total{pod="exec",namespace="other"} 1',pods,100),[])
        for uid in ['uid1','uid2']:
            r=c.observe('cadvisor','n',f'container_cpu_cfs_periods_total{{pod="exec",namespace="bench",id="{uid}"}} 1',pods,100)
            self.assertNotIn('delta',r[0])
        self.assertEqual(len(c.summary),2)

    def test_disk_and_cpu_labels_remain_separate(self):
        c=m.Counters()
        rows=c.observe('node-exporter','n','node_cpu_seconds_total{cpu="0",mode="iowait"} 12\nnode_disk_read_time_seconds_total{device="nvme1n1"} 5\nnode_disk_read_time_seconds_total{device="md127"} 5\nnode_scrape_collector_success{collector="pressure"} 0\n',{},100)
        self.assertEqual(len(rows),4)
        self.assertEqual(rows[-1]['value'],0)
        self.assertEqual(len(c.summary),4)

    def test_derived_throttle_and_disk_latency(self):
        c=m.Counters()
        for stamp, scale in [(100, 1), (110, 2)]:
            c.observe('node-exporter','n', f'node_disk_reads_completed_total{{device="nvme1n1"}} {100*scale}\nnode_disk_read_time_seconds_total{{device="nvme1n1"}} {scale}\nnode_disk_io_time_seconds_total{{device="nvme1n1"}} {2*scale}\nnode_cpu_seconds_total{{cpu="0",mode="iowait"}} {scale}\nnode_cpu_seconds_total{{cpu="0",mode="idle"}} {9*scale}', {}, stamp)
            c.observe('cadvisor','n',f'container_cpu_cfs_periods_total{{pod="exec",namespace="bench",container="spark"}} {100*scale}\ncontainer_cpu_cfs_throttled_periods_total{{pod="exec",namespace="bench",container="spark"}} {25*scale}', {'exec':{'metadata':{'namespace':'bench'}}}, stamp)
        r=m.report(list(c.summary.values()))
        self.assertEqual(r['nodes']['n']['disks']['nvme1n1']['readAwaitMilliseconds'],10)
        self.assertEqual(r['nodes']['n']['disks']['nvme1n1']['busyPercent'],20)
        self.assertEqual(r['nodes']['n']['cpuIowaitPercent'],10)
        self.assertEqual(r['containers'][0]['throttledPeriodsPercent'],25)

    def test_nvme_microseconds_alias_and_histogram_deltas(self):
        c=m.Counters()
        for stamp, scale in [(100, 1), (115, 2)]:
            body=json.dumps(dict(timestamp=stamp, errors=[], devices=[dict(device='nvme1n1', stats=dict(total_read_ops=10*scale, total_read_time=1000000*scale, ec2_instance_ebs_performance_exceeded_tp=3000000*scale, read_io_latency_histogram=dict(bins=[dict(lower=0,upper=8,count=scale),dict(lower=8,upper=16,count=9*scale)])))]))
            c.observe('nvme','n',m.nvme_metrics(body),{},stamp)
        report=m.report(list(c.summary.values()))['nodes']['n']['nvme']['nvme1n1']
        self.assertEqual(report['node_nvme_instance_throughput_exceeded_seconds_total']['delta'],3)
        self.assertEqual(report['node_nvme_read_time_seconds_total']['delta'],1)
        self.assertEqual(report['readLatencyPercentileBounds']['p95UpperBoundUs'],16)

    def test_nvme_unavailable_is_not_zero(self):
        with self.assertRaises(RuntimeError):m.nvme_metrics(json.dumps(dict(errors=[dict(device='nvme1n1',error='unsupported')],devices=[])))
        with self.assertRaises(RuntimeError):m.nvme_metrics(json.dumps(dict(timestamp=1,errors=[],devices=[])))

    def test_tcp_extended_counters_and_socket_gauges(self):
        c=m.Counters()
        for stamp, scale in [(100,1),(110,2)]:
            c.observe('node-exporter','n', f'node_netstat_TcpExt_TCPTimeouts {3*scale}\nnode_netstat_Tcp_RetransSegs {10*scale}\nnode_netstat_Tcp_OutSegs {1000*scale}\nnode_sockstat_TCP_inuse {5*scale}\nnode_network_receive_bytes_total{{device="enp39s0"}} {100*scale}', {}, stamp)
        r=m.report(list(c.summary.values()))['nodes']['n']
        self.assertEqual(r['tcp']['node_netstat_TcpExt_TCPTimeouts'],0.3)
        self.assertEqual(r['sockets']['node_sockstat_TCP_inuse'],10)
        self.assertEqual(r['tcpRetransmissionsPerOutboundSegmentPercent'],1)
        self.assertEqual(r['interfacePeakBitsPerSecond']['enp39s0']['node_network_receive_bytes_total'],80)

if __name__=='__main__': unittest.main()
