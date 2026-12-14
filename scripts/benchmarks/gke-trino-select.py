#!/usr/bin/env python3
"""Plan/deploy/measure/remove a cache-disabled Trino cluster on existing GKE nodes."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('trino_select', Path(__file__).with_name('trino-select.py'))
trino = importlib.util.module_from_spec(spec)
spec.loader.exec_module(trino)
NS = 'spark-bench'
APP = 'trino-bench'
SELECTOR = 'benchmark-engine=trino'


def props(values):
    return ''.join(k+'='+str(v)+'\n' for k,v in sorted(values.items()))


def role_config(runtime, connection, role, concurrency, threads):
    coordinator = role == 'coordinator'
    server = dict(runtime['server'], **{
        'coordinator': str(coordinator).lower(),
        'discovery.uri': 'http://trino-bench:8080',
        'node-scheduler.include-coordinator': 'false',
        'query.max-memory': '110GB',
        'query.max-total-memory': '120GB',
        'query.max-memory-per-node': '4GB' if coordinator else '22GB',
        'memory.heap-headroom-per-node': '4GB' if coordinator else '8GB',
        'task.concurrency': str(concurrency),
        'task.max-worker-threads': str(threads)})
    catalog = dict(runtime['catalog'], **{
        'iceberg.rest-catalog.uri': 'http://iceberg-rest:8181',
        'iceberg.rest-catalog.warehouse': 'gs://'+connection['bucket']+'/warehouse',
        'gcs.project-id': connection['project']})
    jvm = ['-server', '-Xmx15G' if coordinator else '-Xmx32G', '-XX:+UseG1GC',
           '-XX:G1HeapRegionSize=32M', '-XX:+ExplicitGCInvokesConcurrent',
           '-XX:+ExitOnOutOfMemoryError', '-XX:-OmitStackTraceInFastThrow',
           '-XX:ReservedCodeCacheSize=256M', '-Djdk.nio.maxCachedBufferSize=2000000']
    return {'config.properties': props(server), 'jvm.config': '\n'.join(jvm)+'\n',
            'node.properties': 'node.environment=benchmark\nnode.data-dir=/data/trino\n',
            'log.properties': 'io.trino=INFO\n', 'bench.properties': props(catalog)}


def manifests(connection, runtime, concurrency=8, threads=6):
    """Immutable per-role config prevents a reload from silently enabling caches."""
    objects = []
    configs = {}
    for role, replicas, memory in [('coordinator', 1, '18Gi'), ('worker', 5, '38Gi')]:
        data = role_config(runtime, connection, role, concurrency, threads)
        digest = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
        name = APP+'-'+role
        config_name = name+'-'+digest[:12]
        configs[role] = dict(name=config_name, sha256=digest, data=data)
        labels = {'app': APP, 'benchmark-engine': 'trino', 'benchmark-role': role}
        objects.append(dict(apiVersion='v1', kind='ConfigMap',
                            metadata=dict(name=config_name, namespace=NS, labels=labels), immutable=True, data=data))
        mounts = [{'name':'config', 'mountPath':'/etc/trino/'+key, 'subPath':key, 'readOnly':True}
                  for key in ['config.properties','jvm.config','node.properties','log.properties']]
        mounts += [{'name':'config','mountPath':'/etc/trino/catalog/bench.properties',
                    'subPath':'bench.properties','readOnly':True},
                   {'name':'data','mountPath':'/data/trino'}]
        pod_spec = dict(serviceAccountName='spark-bench', terminationGracePeriodSeconds=30,
                        nodeSelector={'cloud.google.com/gke-nodepool':'benchmark'},
                        tolerations=[dict(key='kubernetes.io/arch',operator='Equal',value='arm64',effect='NoSchedule')],
                        securityContext={'fsGroup':1000},
                        volumes=[{'name':'config','configMap':{'name':config_name}}, {'name':'data','emptyDir':{}}],
                        containers=[dict(name='trino',image=runtime['image'],ports=[{'containerPort':8080}],
                            resources={'requests':{'cpu':'5','memory':memory,'ephemeral-storage':'10Gi'},
                                       'limits':{'cpu':'5','memory':memory,'ephemeral-storage':'100Gi'}},
                            volumeMounts=mounts,
                            readinessProbe={'httpGet':{'path':'/v1/info','port':8080},'periodSeconds':5},
                            startupProbe={'httpGet':{'path':'/v1/info','port':8080},'periodSeconds':5,'failureThreshold':120})])
        if role == 'worker':
            pod_spec['topologySpreadConstraints'] = [dict(maxSkew=1, topologyKey='kubernetes.io/hostname',
                whenUnsatisfiable='DoNotSchedule', labelSelector={'matchLabels':labels})]
        else:
            pod_spec['affinity'] = {'podAffinity':{'requiredDuringSchedulingIgnoredDuringExecution':[
                {'labelSelector':{'matchLabels':{'app':'iceberg-rest'}},'topologyKey':'kubernetes.io/hostname'}]}}
        objects.append(dict(apiVersion='apps/v1',kind='Deployment',metadata=dict(name=name,namespace=NS,labels=labels),
            spec=dict(replicas=replicas,strategy={'type':'Recreate'},selector={'matchLabels':labels},
                template=dict(metadata={'labels':labels,'annotations':{'benchmark-config-sha256':digest}},spec=pod_spec))))
    objects.append(dict(apiVersion='v1',kind='Service',metadata=dict(name=APP,namespace=NS,labels={'benchmark-engine':'trino'}),
                        spec=dict(selector={'app':APP,'benchmark-role':'coordinator'},ports=[{'port':8080,'targetPort':8080}])))
    return {'apiVersion':'v1','kind':'List','items':objects}, configs


def make_plan(args):
    connection = json.loads(args.connection.read_text())
    runtime = json.loads((ROOT/'config/engines/trino.json').read_text())
    state, reference_manifest, queries = trino.load_reference(args.reference, args.query_ids.split(',') if args.query_ids else None)
    destination = args.output.resolve()
    destination.mkdir(parents=True, exist_ok=False)
    manifest, configs = manifests(connection, runtime, args.task_concurrency, args.worker_threads)
    trino.write(destination/'kubernetes.json', manifest)
    # Allowlist only the small reference artifacts needed by the adapter.
    ref = destination/'reference'
    ref.mkdir()
    for name in ['query-suite.json','query-validation.json','status.json','table-state.json','manifest.json']:
        (ref/name).write_bytes((args.reference/name).read_bytes())
    if any(q['id']=='Q15' for q in queries):
        (ref/'zero-match-selection.json').write_bytes((args.reference/'zero-match-selection.json').read_bytes())
    for query in queries:
        name = query['id']+'-map.sql'
        (ref/name).write_bytes((args.reference/name).read_bytes())
        (destination/(query['id']+'.sql')).write_text(query['sql']+';\n')
    plan = dict(context=connection['context'], namespace=NS, engine=runtime, configs=configs,
                expectedNodes=args.expected_nodes, expectedNodeVcpus=args.expected_node_vcpus,
                expectedMachineType=connection.get('machine_type'),
                workers=5, cpuPerWorker=5, heapGiBPerWorker=32, podGiBPerWorker=38,
                coordinator=dict(cpu=5,heapGiB=15,podGiB=18),
                taskConcurrency=args.task_concurrency, maxWorkerThreads=args.worker_threads,
                warmups=args.warmups, repetitions=args.repetitions, selectedQueries=[q['id'] for q in queries],
                input=state, sourceReferenceManifest=reference_manifest,
                kubernetesSha256=hashlib.sha256((destination/'kubernetes.json').read_bytes()).hexdigest(),
                lifecycle=['Deploy only to existing, reviewed matching nodes/catalog; no infrastructure creation.',
                           'Run serially with Spark stopped; collect results and logs.',
                           'Remove Trino deployments/services/configmaps using this adapter stop command.',
                           'Use the GKE guide reviewed Terraform teardown for billable compute; retain catalog/data.'])
    trino.write(destination/'plan.json', plan)
    print(destination/'plan.json')


class Cluster:
    def __init__(self, path, cleanup_only=False):
        self.path = path.resolve()
        self.plan = json.loads((self.path/'plan.json').read_text())
        self.prefix = ['kubectl','--context',self.plan['context'],'-n',NS]
        if cleanup_only:
            return
        if hashlib.sha256((self.path/'kubernetes.json').read_bytes()).hexdigest() != self.plan['kubernetesSha256']:
            raise RuntimeError('Kubernetes manifest changed after planning; render a new plan')
        for expected in self.plan['configs'].values():
            catalog = dict(line.split('=',1) for line in expected['data']['bench.properties'].splitlines())
            for key, value in {'fs.cache.enabled':'false','iceberg.metadata-cache.enabled':'false',
                               'iceberg.security':'read_only',
                               'iceberg.rest-catalog.case-insensitive-name-matching':'false',
                               'iceberg.rest-catalog.case-insensitive-name-matching.namespace-cache.enabled':'false'}.items():
                if catalog.get(key) != value:
                    raise RuntimeError('Trino cache/read-only policy is missing: '+key)

    def output(self, *args):
        return subprocess.check_output(self.prefix+list(args), text=True)

    def json(self, *args):
        return json.loads(self.output(*args))

    def preflight(self):
        nodes = self.json('get','nodes','-l','cloud.google.com/gke-nodepool=benchmark','-o','json')['items']
        if len(nodes) != self.plan['expectedNodes']:
            raise RuntimeError('Node count differs from reviewed plan')
        for node in nodes:
            if int(node['status']['capacity']['cpu']) != self.plan['expectedNodeVcpus']:
                raise RuntimeError('Node vCPU count differs from matched hardware plan')
            machine = node['metadata']['labels']['node.kubernetes.io/instance-type']
            if self.plan['expectedMachineType'] and machine != self.plan['expectedMachineType']:
                raise RuntimeError('Machine type differs from connection/plan')
            if not any(x['type']=='Ready' and x['status']=='True' for x in node['status']['conditions']):
                raise RuntimeError('Benchmark node is not ready')
        pods = self.json('get','pods','-o','json')['items']
        for pod in pods:
            labels = pod['metadata'].get('labels', {})
            if pod['status']['phase'] in ('Pending','Running') and (labels.get('spark-role') in ('driver','executor')
                    or pod['metadata']['name'].startswith('map-')):
                raise RuntimeError('Stop Spark before deploying/measuring Trino')
        if not any(p['metadata'].get('labels',{}).get('app') == 'iceberg-rest'
                   and any(x['type']=='Ready' and x['status']=='True' for x in p['status'].get('conditions',[])) for p in pods):
            raise RuntimeError('Existing retained Iceberg REST catalog must be ready')
        return nodes

    def deploy(self):
        self.preflight()
        if self.json('get','pods','-l',SELECTOR,'-o','json')['items']:
            raise RuntimeError('Remove existing Trino pods before deploying a new plan')
        subprocess.run(self.prefix+['apply','-f',str(self.path/'kubernetes.json')], check=True)
        for role in ['coordinator','worker']:
            subprocess.run(self.prefix+['rollout','status','deployment/'+APP+'-'+role,'--timeout=900s'], check=True)

    def verify_configs(self):
        for role, expected in self.plan['configs'].items():
            config = self.json('get','configmap',expected['name'],'-o','json')
            if config.get('data') != expected['data'] or not config.get('immutable'):
                raise RuntimeError('Live cache/resource config differs from the plan')
        pods = self.json('get','pods','-l',SELECTOR,'-o','json')['items']
        if len(pods) != 6:
            raise RuntimeError('Expected exactly one coordinator and five workers')
        for pod in pods:
            role = pod['metadata']['labels']['benchmark-role']
            expected = self.plan['configs'][role]
            if (pod['metadata'].get('annotations',{}).get('benchmark-config-sha256') != expected['sha256']
                    or pod['spec']['containers'][0]['image'] != self.plan['engine']['image']
                    or next(v['configMap']['name'] for v in pod['spec']['volumes'] if v['name']=='config') != expected['name']):
                raise RuntimeError('Pod runtime/config differs from plan')
            resources = pod['spec']['containers'][0]['resources']
            memory = '18Gi' if role == 'coordinator' else '38Gi'
            if any(resources[k].get('cpu') != '5' or resources[k].get('memory') != memory for k in ['limits','requests']):
                raise RuntimeError('Pod resource limits differ from Spark-matched budget')
            if not any(x['type']=='Ready' and x['status']=='True' for x in pod['status'].get('conditions',[])):
                raise RuntimeError('Trino pod is not ready')
        return pods

    def measure(self, port, io_counters=False):
        nodes = self.preflight()
        pods = self.verify_configs()
        destination = self.path/'measurement'
        destination.mkdir(exist_ok=False)
        trino.write(destination/'nodes.json', nodes)
        trino.write(destination/'pods.json', pods)
        stop = destination/'stop-monitor'
        forward = monitor = None
        try:
            with (destination/'port-forward.log').open('w') as stream:
                forward = subprocess.Popen(self.prefix+['port-forward','--address','127.0.0.1','service/'+APP,f'{port}:8080'],stdout=stream,stderr=subprocess.STDOUT)
            client = trino.Client(f'http://127.0.0.1:{port}')
            deadline = time.monotonic()+60
            while True:
                if forward.poll() is not None:
                    raise RuntimeError('Port-forward failed; see saved log')
                try:
                    client.request('GET','/v1/info')
                    break
                except Exception:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(1)
            with (destination/'monitor.log').open('w') as stream:
                monitor_args = [sys.executable,str(ROOT/'scripts/monitoring/monitor-utilization.py'),
                    '--context',self.plan['context'],'--namespace',NS,'--output',str(destination/'utilization'),
                    '--interval','10','--stop-file',str(stop)]
                if io_counters:
                    monitor_args += ['--detailed','true']
                monitor = subprocess.Popen(monitor_args,stdout=stream,stderr=subprocess.STDOUT)
            trino.run_suite(client,self.path/'reference',destination/'results',self.plan['selectedQueries'],
                            self.plan['warmups'],self.plan['repetitions'],5,self.plan['engine']['version'])
            self.verify_configs()
        finally:
            stop.touch()
            if monitor:
                try:
                    monitor.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    monitor.terminate()
                    monitor.wait(timeout=10)
            if forward:
                forward.terminate()
                forward.wait(timeout=10)
            for pod in pods:
                name = pod['metadata']['name']
                with (destination/(name+'.log')).open('w') as stream:
                    subprocess.run(self.prefix+['logs',name,'--all-containers=true'],stdout=stream,stderr=subprocess.STDOUT)

    def stop(self):
        # This only removes engine resources. It never deletes nodes/catalog/data.
        subprocess.run(self.prefix+['delete','deployment,service,configmap','-l',SELECTOR,'--wait=true'],check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    plan = sub.add_parser('plan', help='Offline only: render a reviewable plan')
    plan.add_argument('--connection', type=Path, required=True)
    plan.add_argument('--reference', type=Path, required=True)
    plan.add_argument('--output', type=Path, required=True)
    plan.add_argument('--query-ids', help='Comma-separated IDs; default full suite')
    plan.add_argument('--expected-nodes', type=int, choices=range(1,6), default=2)
    plan.add_argument('--expected-node-vcpus', type=int, choices=[16,24,32,48,64], default=16)
    plan.add_argument('--task-concurrency', type=int, choices=[1,2,4,8,16,32], default=8)
    plan.add_argument('--worker-threads', type=int, choices=range(1,33), default=6)
    plan.add_argument('--warmups', type=int, choices=range(3), default=1)
    plan.add_argument('--repetitions', type=int, choices=range(1,11), default=2)
    for action in ['deploy','run','stop']:
        command = sub.add_parser(action)
        command.add_argument('--plan', type=Path, required=True, help='Directory containing plan.json')
        if action == 'run':
            command.add_argument('--port', type=int, default=18080)
            command.add_argument('--io-counters', action='store_true', help='Collect read-only cAdvisor/node-exporter counters; no sampling profiler')
    args = parser.parse_args()
    if args.action == 'plan':
        make_plan(args)
    else:
        cluster = Cluster(args.plan, cleanup_only=args.action == 'stop')
        if args.action == 'deploy':
            cluster.deploy()
        elif args.action == 'run':
            cluster.measure(args.port, args.io_counters)
        else:
            cluster.stop()


if __name__ == '__main__':
    main()
