"""Kubelet/cAdvisor and node-exporter counters; no Prometheus server required."""
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import re
import subprocess
import time

LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s+(\S+))?$')
LABEL = re.compile(r'(\w+)="((?:\\.|[^"\\])*)"')
CONTAINER = ('container_cpu_cfs_', 'container_cpu_usage_seconds_total',
             'container_cpu_user_seconds_total', 'container_cpu_system_seconds_total', 'container_fs_reads_', 'container_fs_writes_',
             'container_fs_io_', 'container_network_', 'container_pressure_')
NODE = ('node_cpu_seconds_total', 'node_disk_', 'node_network_', 'node_netstat_Tcp_', 'node_netstat_TcpExt_', 'node_sockstat_',
        'node_pressure_', 'node_scrape_collector_success', 'node_ethtool_', 'node_nvme_')


def parse(text):
    for line in text.splitlines():
        if line.startswith('#'):
            continue
        match = LINE.fullmatch(line)
        if not match:
            continue
        value = float(match[3])
        if not math.isfinite(value):
            continue
        labels = {k: json.loads('"' + v + '"') for k, v in LABEL.findall(match[2] or '')}
        yield match[1], labels, value, float(match[4]) / 1000 if match[4] else None


def nvme_metrics(body):
    document = json.loads(body)
    if document.get('errors'):
        raise RuntimeError('NVMe statistics unavailable: ' + json.dumps(document['errors']))
    mapping = {
        'total_read_ops': ('read_ops_total', 1),
        'total_write_ops': ('write_ops_total', 1),
        'total_read_bytes': ('read_bytes_total', 1),
        'total_write_bytes': ('write_bytes_total', 1),
        'total_read_time': ('read_time_seconds_total', 1e-6),
        'total_write_time': ('write_time_seconds_total', 1e-6),
        'ebs_volume_performance_exceeded_iops': ('volume_iops_exceeded_seconds_total', 1e-6),
        'ebs_volume_performance_exceeded_tp': ('volume_throughput_exceeded_seconds_total', 1e-6),
        'ec2_instance_performance_exceeded_iops': ('instance_iops_exceeded_seconds_total', 1e-6),
        'ec2_instance_performance_exceeded_tp': ('instance_throughput_exceeded_seconds_total', 1e-6),
        'ec2_instance_ebs_performance_exceeded_iops': ('instance_iops_exceeded_seconds_total', 1e-6),
        'ec2_instance_ebs_performance_exceeded_tp': ('instance_throughput_exceeded_seconds_total', 1e-6),
        'instance_store_volume_performance_exceeded_iops': ('instance_iops_exceeded_seconds_total', 1e-6),
        'instance_store_volume_performance_exceeded_tp': ('instance_throughput_exceeded_seconds_total', 1e-6),
        'volume_queue_length': ('queue_length', 1),
    }
    lines = []
    for device in document.get('devices', []):
        values = device['stats']
        if 'total_read_ops' not in values:
            values = next((v for v in values.values() if isinstance(v, dict) and 'total_read_ops' in v), {})
        if not values:
            raise RuntimeError('Unrecognized NVMe statistics format')
        label = '{device=' + json.dumps(device['device']) + '}'
        for key, (metric, scale) in mapping.items():
            if key in values:
                lines.append('node_nvme_' + metric + label + ' ' + str(values[key] * scale) + ' ' + str(document['timestamp'] * 1000))
        for operation in ['read', 'write']:
            for bucket in values.get(operation + '_io_latency_histogram', {}).get('bins', []):
                labels = '{device=' + json.dumps(device['device']) + ',lower_us=' + json.dumps(str(bucket['lower'])) + ',upper_us=' + json.dumps(str(bucket['upper'])) + '}'
                lines.append('node_nvme_' + operation + '_latency_bin_ops_total' + labels + ' ' + str(bucket['count']) + ' ' + str(document['timestamp'] * 1000))
    if not lines:
        raise RuntimeError('No NVMe device statistics')
    return '\n'.join(lines)


class Counters:
    def __init__(self):
        self.previous = {}
        self.summary = {}

    def observe(self, source, node, body, pods, observed):
        rows = []
        for metric, labels, value, timestamp in parse(body):
            if source == 'cadvisor':
                if not metric.startswith(CONTAINER) or labels.get('pod') not in pods or labels.get('namespace') != pods[labels['pod']]['metadata']['namespace']:
                    continue
                # Network counters live on the pod sandbox. Keep its identity separate;
                # don't add them again to every executor container.
            elif not metric.startswith(NODE):
                continue
            stamp = timestamp if timestamp is not None else observed
            key = (source, node, metric, tuple(sorted(labels.items())))
            row = dict(source=source, node=node, metric=metric, labels=labels, timestamp=stamp, value=value)
            previous = self.previous.get(key)
            counter = metric.endswith('_total') or ('node_ethtool_' in metric and 'allowance_exceeded' in metric) or metric.startswith('node_netstat_TcpExt_') or metric in {'node_netstat_Tcp_ActiveOpens', 'node_netstat_Tcp_PassiveOpens', 'node_netstat_Tcp_AttemptFails', 'node_netstat_Tcp_EstabResets', 'node_netstat_Tcp_RetransSegs', 'node_netstat_Tcp_InSegs', 'node_netstat_Tcp_OutSegs', 'node_netstat_Tcp_InErrs', 'node_netstat_Tcp_OutRsts'}
            if previous and stamp <= previous[0]:
                continue  # cached kubelet sample: never count twice
            if previous and counter:
                elapsed, delta = stamp - previous[0], value - previous[1]
                if delta >= 0 and elapsed <= 60:
                    row.update(delta=delta, intervalSeconds=elapsed, ratePerSecond=delta / elapsed)
                else:
                    row['gapOrReset'] = True
            self.previous[key] = (stamp, value)
            entry = self.summary.setdefault(key, dict(source=source, node=node, metric=metric, labels=labels,
                                                       samples=0, coveredSeconds=0, counterDelta=0, resetsOrGaps=0,
                                                       firstTimestamp=stamp, lastTimestamp=stamp, maxValue=value, minValue=value))
            entry['samples'] += 1
            entry['lastTimestamp'] = stamp
            entry['maxValue'] = max(entry['maxValue'], value)
            entry['minValue'] = min(entry['minValue'], value)
            if 'delta' in row:
                entry['counterDelta'] += row['delta']
                entry['coveredSeconds'] += row['intervalSeconds']
                entry['maxRatePerSecond'] = max(entry.get('maxRatePerSecond', 0), row['ratePerSecond'])
                entry['averageRatePerSecond'] = entry['counterDelta'] / entry['coveredSeconds']
            if row.get('gapOrReset'):
                entry['resetsOrGaps'] += 1
            rows.append(row)
        return rows


def report(metrics):
    nodes, containers = {}, {}
    for entry in metrics:
        node, metric, labels = entry['node'], entry['metric'], entry['labels']
        rate = entry.get('averageRatePerSecond')
        if entry['source'] in ['node-exporter', 'nvme']:
            group = nodes.setdefault(node, {'cpuSecondsPerSecondByMode': {}, 'disks': {}, 'interfaces': {}, 'pressureSecondsPerSecond': {}, 'tcp': {}, 'nvme': {}, 'networkAllowanceCounters': {}, 'collectorSuccess': {}})
            if metric == 'node_cpu_seconds_total' and rate is not None:
                mode = labels['mode']
                group['cpuSecondsPerSecondByMode'][mode] = group['cpuSecondsPerSecondByMode'].get(mode, 0) + rate
            elif metric.startswith('node_disk_'):
                group['disks'].setdefault(labels['device'], {})[metric] = rate if metric.endswith('_total') else entry['maxValue']
            elif metric.startswith('node_network_'):
                group['interfaces'].setdefault(labels['device'], {})[metric] = rate
                if metric in ['node_network_receive_bytes_total', 'node_network_transmit_bytes_total']:
                    group.setdefault('interfacePeakBitsPerSecond', {}).setdefault(labels['device'], {})[metric] = entry.get('maxRatePerSecond') * 8 if entry.get('maxRatePerSecond') is not None else None
            elif metric.startswith('node_pressure_'):
                group['pressureSecondsPerSecond'][metric] = rate
            elif metric.startswith('node_nvme_'):
                device = group['nvme'].setdefault(labels['device'], {})
                value = dict(delta=entry['counterDelta'] if entry['coveredSeconds'] else None, averageRate=rate, maxValue=entry['maxValue'])
                if '_latency_bin_' in metric:
                    device.setdefault(metric, []).append(dict(lowerUs=float(labels['lower_us']), upperUs=float(labels['upper_us']), **value))
                else:
                    device[metric] = value
            elif metric.startswith('node_ethtool_'):
                group['networkAllowanceCounters'].setdefault(labels.get('device', 'unknown'), {})[metric] = dict(delta=entry['counterDelta'] if entry['coveredSeconds'] else None, lastOrMaxValue=entry['maxValue'])
            elif metric.startswith(('node_netstat_Tcp_', 'node_netstat_TcpExt_')):
                group['tcp'][metric] = rate if entry['coveredSeconds'] else (entry['maxValue'] if metric == 'node_netstat_Tcp_CurrEstab' else None)
            elif metric.startswith('node_sockstat_'):
                group.setdefault('sockets', {})[metric] = entry['maxValue']
            elif metric == 'node_scrape_collector_success':
                group['collectorSuccess'][labels['collector']] = entry['minValue']
        elif metric.startswith('container_cpu_'):
            key = (node, labels.get('pod'), labels.get('container'), labels.get('id'))
            group = containers.setdefault(key, dict(node=node, pod=labels.get('pod'), container=labels.get('container'), cgroup=labels.get('id')))
            group[metric] = entry.get('counterDelta') if entry.get('coveredSeconds') else None
    for group in nodes.values():
        modes = group['cpuSecondsPerSecondByMode']
        # guest/guest_nice are already included in user/nice by Linux.
        total = sum(v for k, v in modes.items() if k not in ['guest', 'guest_nice'])
        group['cpuIowaitPercent'] = 100 * modes['iowait'] / total if total and 'iowait' in modes else None
        for disk in group['disks'].values():
            busy = disk.get('node_disk_io_time_seconds_total')
            disk['busyPercent'] = busy * 100 if busy is not None else None
            disk['averageQueueDepth'] = disk.get('node_disk_io_time_weighted_seconds_total')
            for op in ['read', 'write']:
                duration = disk.get('node_disk_' + op + '_time_seconds_total')
                count = disk.get('node_disk_' + ('reads' if op == 'read' else 'writes') + '_completed_total')
                disk[op + 'AwaitMilliseconds'] = duration / count * 1000 if duration is not None and count else None
    for group in nodes.values():
        tcp = group['tcp']
        out = tcp.get('node_netstat_Tcp_OutSegs')
        retrans = tcp.get('node_netstat_Tcp_RetransSegs')
        group['tcpRetransmissionsPerOutboundSegmentPercent'] = 100 * retrans / out if retrans is not None and out else None
        for device in group['nvme'].values():
            for operation in ['read', 'write']:
                bins = sorted(device.get('node_nvme_' + operation + '_latency_bin_ops_total', []), key=lambda b: b['upperUs'])
                total = sum(b['delta'] or 0 for b in bins)
                percentiles = {}
                for q in [0.5, 0.95, 0.99]:
                    seen = 0
                    for bucket in bins:
                        seen += bucket['delta'] or 0
                        if total and seen >= total * q:
                            percentiles['p' + str(int(q * 100)) + 'UpperBoundUs'] = bucket['upperUs']
                            break
                device[operation + 'LatencyPercentileBounds'] = percentiles
    for group in containers.values():
        periods = group.get('container_cpu_cfs_periods_total')
        throttled = group.get('container_cpu_cfs_throttled_periods_total')
        group['throttledPeriodsPercent'] = throttled / periods * 100 if periods and throttled is not None else None
    return dict(nodes=nodes, containers=list(containers.values()))


class Detailed:
    def __init__(self, directory, command, namespace):
        self.directory = Path(directory) / 'detailed'
        self.directory.mkdir(exist_ok=True)
        self.command, self.namespace = command, namespace
        self.counters = Counters()
        self.errors = 0

    def fetch(self, task):
        source, node, url = task
        result = subprocess.run(self.command + ['get', '--raw', url], capture_output=True, text=True, timeout=15)
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return source, node, result.stdout, time.time()

    def collect(self, nodes, pods, exporters):
        tasks = [('cadvisor', node['metadata']['name'], '/api/v1/nodes/' + node['metadata']['name'] + '/proxy/metrics/cadvisor') for node in nodes]
        tasks += [('node-exporter', p['spec']['nodeName'], '/api/v1/namespaces/' + self.namespace + '/pods/' + p['metadata']['name'] + ':9100/proxy/metrics') for p in exporters if p.get('status', {}).get('phase') == 'Running' and p['metadata']['labels'].get('app') == 'benchmark-node-exporter']
        tasks += [('nvme', p['spec']['nodeName'], '/api/v1/namespaces/' + self.namespace + '/pods/' + p['metadata']['name'] + '/log?container=nvme&tailLines=1') for p in exporters if p.get('status', {}).get('phase') == 'Running' and p['metadata']['labels'].get('app') == 'benchmark-nvme-metrics']
        with ThreadPoolExecutor(max_workers=10) as pool, (self.directory / 'counters.jsonl').open('a') as raw, (self.directory / 'errors.jsonl').open('a') as errors:
            futures = [(task, pool.submit(self.fetch, task)) for task in tasks]
            for task, future in futures:
                try:
                    source, node, body, observed = future.result()
                    if source == 'nvme':
                        with (self.directory / 'nvme-samples.jsonl').open('a') as nvme:
                            nvme.write(json.dumps(dict(node=node, observedAt=observed, sample=json.loads(body))) + '\n')
                        body = nvme_metrics(body)
                    for row in self.counters.observe(source, node, body, pods, observed):
                        raw.write(json.dumps(row) + '\n')
                except Exception as exc:
                    self.errors += 1
                    errors.write(json.dumps(dict(timestamp=time.time(), source=task[0], node=task[1], error=str(exc))) + '\n')
        resources = list(self.counters.summary.values())
        coverage = []
        for name, pod in pods.items():
            names = {e['metric'] for e in resources if e['source'] == 'cadvisor' and e['labels'].get('pod') == name}
            coverage.append(dict(pod=name, role=pod['metadata'].get('labels', {}).get('spark-role'),
                                 containers=[dict(name=c['name'], cpuLimit=c.get('resources', {}).get('limits', {}).get('cpu')) for c in pod['spec']['containers']],
                                 cpuThrottlingCountersAvailable=any(n.startswith('container_cpu_cfs_') for n in names),
                                 filesystemCountersAvailable=any(n.startswith('container_fs_') for n in names),
                                 networkCountersAvailable=any(n.startswith('container_network_') for n in names)))
        (self.directory / 'coverage.json').write_text(json.dumps(dict(pods=coverage, expectedNodes=len(nodes), nodeExporters=sum(t[0] == 'node-exporter' for t in tasks), nvmeProbes=sum(t[0] == 'nvme' for t in tasks), notes='No CPU limit means no container CFS quota is configured; missing throttling counters are unavailable, not a measured zero. Coverage is based on observed series and can include counters from a container that has finished.'), indent=2) + '\n')
        (self.directory / 'report.json').write_text(json.dumps(report(resources), indent=2) + '\n')
        (self.directory / 'summary.json').write_text(json.dumps(dict(
            status='ok' if resources and not self.errors and sum(t[0] == 'node-exporter' for t in tasks) == len(nodes) and bool(nodes) and all(e['minValue'] == 1 for e in resources if e['metric'] == 'node_scrape_collector_success') else 'partial',
            errors=self.errors, metrics=resources,
            notes='Counter deltas cover observed intervals only, excluding resets and gaps over 60 seconds. Missing metrics are unavailable, never zero. Node metrics include other workloads. Disk busy time is not proof of throttling. CPU throttled seconds can overlap across threads. Network traffic/retransmits do not measure application network wait time. Device layers and pod/container network identities must not be summed blindly.'), indent=2) + '\n')
