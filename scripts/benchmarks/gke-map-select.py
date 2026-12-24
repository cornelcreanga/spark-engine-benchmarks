#!/usr/bin/env python3
"""Build, bootstrap, submit and collect GKE Standard query benchmarks."""
import argparse
import datetime
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import time
import urllib.request
import urllib.error

ROOT=Path(__file__).resolve().parents[2]
STATE=ROOT/'build/gke-select'
NS='spark-bench'


def analytics_files(args):
    if args.engine != 'oss' or args.phase not in ('prepare', 'queries') or args.reference:
        raise ValueError('analytics-s requires separate OSS prepare and queries jobs')
    if (args.phase == 'queries') != bool(args.prepared):
        raise ValueError('Specify --prepared only and always for analytics-s queries')
    if args.phase == 'prepare' and args.query_ids:
        raise ValueError('Cannot select queries during preparation')
    files = {name:(ROOT/'scripts/benchmarks'/name).read_text() for name in (
        'run-analytics-gke.py', 'analytics_tables.py', 'analytics_queries.py', 'analytics_suites.py',
        'analytics_diagnostics.py', 'analytics_timing.py', 'analytics_reference.py', 'analytics_scaled.py',
        'analytics_pages.py', 'analytics_planning.py', 'analytics_extended.py',
        'analytics_extended_reference.py', 'cdc_model.py')}
    for profile in ('ocsf-analytics-v1', 'ocsf-analytics-s'):
        path = 'config/workloads/' + profile + '.properties'
        files[path] = (ROOT/path).read_text()
    if args.prepared:
        state = json.loads(args.prepared.read_text())
        if (state['tables']['map']['table'] != 'bench.analytics_s_v1.events_map'
                or len(state['tables']) != 10 or state['version'] != 'analytics-v1'):
            raise ValueError('Expected the completed S preparation manifest')
        files['prepared.json'] = json.dumps(state, separators=(',', ':'))
    return files


def run(command, **kwargs):
    return subprocess.run(list(map(str,command)),check=True,**kwargs)


def output(command):
    return subprocess.check_output(list(map(str,command)),text=True)


def write(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(value,indent=2)+'\n')


def artifact(coordinate, directory, classifier=''):
    group,name,version=coordinate.split(':')
    filename=name+'-'+version+('-'+classifier if classifier else '')+'.jar'
    url='https://repo.maven.apache.org/maven2/'+group.replace('.','/')+'/'+name+'/'+version+'/'+filename
    dest=directory/filename
    if not dest.exists():urllib.request.urlretrieve(url,dest)
    for algorithm in ['sha512','sha256','sha1']:
        try:
            with urllib.request.urlopen(url+'.'+algorithm,timeout=30) as response:expected=response.read().decode().strip().split()[0]
            break
        except urllib.error.HTTPError as error:
            if error.code!=404:raise
    else:raise RuntimeError('No published checksum: '+filename)
    if hashlib.new(algorithm,dest.read_bytes()).hexdigest()!=expected:raise RuntimeError('Artifact checksum mismatch: '+filename)
    return dest


class Gke:
    def __init__(self,args):
        self.args=args
        self.c=json.loads(args.connection.read_text())
        self.context=self.c['context']
        STATE.mkdir(parents=True,exist_ok=True)

    def kubectl(self,*args,**kwargs):
        return output(['kubectl','--context',self.context,'-n',NS,*args]) if not kwargs else run(['kubectl','--context',self.context,'-n',NS,*args],**kwargs)

    def apply(self,value):
        self.kubectl('apply','-f','-',input=json.dumps(value),text=True)

    def images(self):
        # Only the small application JAR crosses the workstation uplink. Public runtime
        # JARs are fetched in-region by checksum-verified init containers.
        run(['./gradlew',':jobs-spark40:jar'])
        cache=STATE/'artifact-cache';cache.mkdir(exist_ok=True)
        coordinates=[('org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0',''),
                     ('org.apache.iceberg:iceberg-gcp-bundle:1.12.0',''),
                     ('com.google.cloud.bigdataoss:gcs-connector:3.1.23','shaded'),
                     ('org.apache.datafusion:comet-spark-spark4.1_2.13:1.2.0','')]
        artifacts=[]
        for coordinate,classifier in coordinates:
            if coordinate.startswith('org.apache.datafusion:'):
                previous=ROOT/'build/minikube-prototype/comet-spark-spark4.1_2.13-1.2.0.jar'
                if previous.exists() and not (cache/previous.name).exists():shutil.copy2(previous,cache/previous.name)
            path=artifact(coordinate,cache,classifier)
            group,name,version=coordinate.split(':')
            uri='https://repo.maven.apache.org/maven2/'+group.replace('.','/')+'/'+name+'/'+version+'/'+path.name
            artifacts.append(dict(filename=path.name,uri=uri,sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
        jar=ROOT/'jobs/spark40/build/libs/spark-bench-jobs-spark40.jar'
        digest=hashlib.sha256(jar.read_bytes()).hexdigest()
        uri='gs://'+self.c['bucket']+'/runtime/'+digest+'/spark-bench-jobs.jar'
        run(['gcloud','storage','cp',jar,uri,'--quiet'])
        files={}
        for rel in ['base.properties','resources/default/common.properties','workloads/ocsf-default.properties',
                    'workloads/ocsf-10g-select.properties','workloads/ocsf-200g-select.properties',
                    'calibration/public-profile.json','calibration/public-process-profile.json']:
            files['config/'+rel]=(ROOT/'config'/rel).read_text()
        for name in ['run-select.py','run-map-select.py']:files[name]=(ROOT/'scripts/benchmarks'/name).read_text()
        for path in (ROOT/'sql/select').glob('*.json'):files['sql/'+path.name]=path.read_text()
        write(STATE/'runtime-base.json',dict(application=dict(uri=uri,sha256=digest),files=files,
                                           artifacts=dict(oss=artifacts[:3],comet=artifacts)))
        spark='apache/spark@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7'
        init='python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34'
        catalog='apache/iceberg-rest-fixture@sha256:f7d679d30ac9c640bdeb2c015dff533cd3c8f1c7d491ebcb5d436f9a42db1d6f'
        write(STATE/'images.json',dict(oss=spark,comet=spark,init=init,catalog=catalog))
        print('Pinned public images and runtime checksums recorded; application JAR staged privately',flush=True)

    def runtime(self, engine, name, extra_files=None):
        images=json.loads((STATE/'images.json').read_text())
        base=json.loads((STATE/'runtime-base.json').read_text())
        config_name=name+'-runtime'
        volumes=[{'name':'benchmark-runtime','emptyDir':{}},{'name':'runtime-config','configMap':{'name':config_name}}]
        init={'name':'benchmark-runtime','image':images['init'],'command':['python','/runtime-config/init.py'],
              'securityContext':{'runAsUser':185,'runAsGroup':185},
              'resources':{'requests':{'cpu':'100m','memory':'64Mi'},'limits':{'cpu':'1','memory':'128Mi'}},
              'volumeMounts':[{'name':'benchmark-runtime','mountPath':'/runtime'},
                              {'name':'runtime-config','mountPath':'/runtime-config','readOnly':True}]}
        template={'apiVersion':'v1','kind':'Pod','metadata':{'labels':{'benchmark-executor-group':name}},'spec':{'tolerations':[{'key':'kubernetes.io/arch','operator':'Equal','value':'arm64','effect':'NoSchedule'}],'securityContext':{'fsGroup':185},'initContainers':[init],
                  'volumes':volumes,'containers':[{'name':'spark-kubernetes-executor',
                   'volumeMounts':[{'name':'benchmark-runtime','mountPath':'/opt/spark/bench'}],
                   'resources':{'requests':{'ephemeral-storage':'50Gi'},'limits':{'ephemeral-storage':'200Gi'}}}]}}
        template['spec']['topologySpreadConstraints']=[dict(maxSkew=1,topologyKey='kubernetes.io/hostname',whenUnsatisfiable='DoNotSchedule',labelSelector={'matchLabels':{'benchmark-executor-group':name}})]
        files=dict(base['files']);files['executor-template.json']=json.dumps(template)
        files.update(extra_files or {})
        payload=dict(application=base['application'],artifacts=base['artifacts'][engine],files=files)
        runtime={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':config_name},
                 'data':{'runtime.json':json.dumps(payload),'init.py':(ROOT/'scripts/benchmarks/gke-runtime-init.py').read_text()}}
        if extra_files:
            # Each runtime is immutable and unique. Avoid kubectl apply's 256 KiB annotation limit.
            self.kubectl('create','-f','-',input=json.dumps(runtime),text=True)
        else:
            self.apply(runtime)
        return volumes,init

    def bootstrap(self):
        c=self.c
        marker=STATE/'event-log-marker';marker.write_bytes(b'')
        run(['gcloud','storage','cp',marker,'gs://'+c['bucket']+'/event-logs/.keep','--quiet'])
        objects=[{'apiVersion':'v1','kind':'Namespace','metadata':{'name':NS}},
          {'apiVersion':'v1','kind':'ServiceAccount','metadata':{'name':'spark-bench','namespace':NS,
           'annotations':{'iam.gke.io/gcp-service-account':c['workload_service_account']}}},
          {'apiVersion':'rbac.authorization.k8s.io/v1','kind':'Role','metadata':{'name':'spark-driver','namespace':NS},
           'rules':[{'apiGroups':[''],'resources':['pods','services','configmaps','persistentvolumeclaims'],
                     'verbs':['get','list','watch','create','delete','deletecollection','patch','update']}]},
          {'apiVersion':'rbac.authorization.k8s.io/v1','kind':'RoleBinding','metadata':{'name':'spark-driver','namespace':NS},
           'roleRef':{'apiGroup':'rbac.authorization.k8s.io','kind':'Role','name':'spark-driver'},
           'subjects':[{'kind':'ServiceAccount','name':'spark-bench','namespace':NS}]},
          {'apiVersion':'v1','kind':'PersistentVolume','metadata':{'name':'sparkbench-catalog'},
           'spec':{'capacity':{'storage':'10Gi'},'accessModes':['ReadWriteOnce'],'persistentVolumeReclaimPolicy':'Retain',
                   'storageClassName':'','claimRef':{'namespace':NS,'name':'catalog-db'},
                   'csi':{'driver':'pd.csi.storage.gke.io','volumeHandle':f"projects/{c['project']}/zones/{c['zone']}/disks/{c['catalog_disk']}",'fsType':'ext4'},
                   'nodeAffinity':{'required':{'nodeSelectorTerms':[{'matchExpressions':[{'key':'topology.gke.io/zone','operator':'In','values':[c['zone']]}]}]}}}},
          {'apiVersion':'v1','kind':'PersistentVolumeClaim','metadata':{'name':'catalog-db','namespace':NS},
           'spec':{'accessModes':['ReadWriteOnce'],'storageClassName':'','volumeName':'sparkbench-catalog','resources':{'requests':{'storage':'10Gi'}}}},
          {'apiVersion':'v1','kind':'Service','metadata':{'name':'iceberg-rest','namespace':NS},
           'spec':{'selector':{'app':'iceberg-rest'},'ports':[{'port':8181,'targetPort':8181}]}},
          {'apiVersion':'apps/v1','kind':'Deployment','metadata':{'name':'iceberg-rest','namespace':NS},
           'spec':{'replicas':1,'strategy':{'type':'Recreate'},'selector':{'matchLabels':{'app':'iceberg-rest'}},
                   'template':{'metadata':{'labels':{'app':'iceberg-rest'}},'spec':{'tolerations':[{'key':'kubernetes.io/arch','operator':'Equal','value':'arm64','effect':'NoSchedule'}],'serviceAccountName':'spark-bench',
                     'securityContext':{'fsGroup':1000},'nodeSelector':{'cloud.google.com/gke-nodepool':'benchmark'},
                     'containers':[{'name':'catalog','image':json.loads((STATE/'images.json').read_text())['catalog'],
                       'env':[{'name':k,'value':v} for k,v in {'CATALOG_URI':'jdbc:sqlite:/var/lib/iceberg-rest/catalog.db',
                          'CATALOG_WAREHOUSE':'gs://'+c['bucket']+'/warehouse','CATALOG_IO__IMPL':'org.apache.iceberg.gcp.gcs.GCSFileIO',
                          'CATALOG_GCS_PROJECT__ID':c['project'],'JAVA_TOOL_OPTIONS':'-Xmx768m'}.items()],
                       'ports':[{'containerPort':8181}],
                       'resources':{'requests':{'cpu':'100m','memory':'1Gi'},'limits':{'memory':'1Gi'}},
                       'readinessProbe':{'httpGet':{'path':'/v1/config','port':8181},'periodSeconds':5},
                       'volumeMounts':[{'name':'db','mountPath':'/var/lib/iceberg-rest'}]}],
                     'volumes':[{'name':'db','persistentVolumeClaim':{'claimName':'catalog-db'}}]}}}}]
        self.apply({'apiVersion':'v1','kind':'List','items':objects})
        self.kubectl('rollout','status','deployment/iceberg-rest','--timeout=600s',stdout=None)

    def submit(self):
        args,c=self.args,self.c
        analytics=getattr(args,'size',None)=='analytics-s'
        extra_files=analytics_files(args) if analytics else None
        if not analytics and getattr(args, 'prepared', None):
            raise ValueError('--prepared is only for analytics-s')
        if args.phase=='retain-sorted' and (args.engine!='oss' or not getattr(args,'expected_snapshot',None)):
            raise ValueError('retain-sorted requires OSS and --expected-snapshot')
        if getattr(args,'drop_smoke',False) and args.phase!='retain-sorted':
            raise ValueError('--drop-smoke is only valid for retain-sorted')
        cached=STATE/'runtime-base.json'
        assets={'run-select.py':ROOT/'scripts/benchmarks/run-select.py',
                'run-map-select.py':ROOT/'scripts/benchmarks/run-map-select.py',
                **{'sql/'+p.name:p for p in (ROOT/'sql/select').glob('*.json')}}
        if not cached.exists():raise RuntimeError('Run the images command to stage the current query runtime before submitting')
        staged=json.loads(cached.read_text())['files']
        if any(staged.get(name)!=path.read_text() for name,path in assets.items()):
            raise RuntimeError('Stale query runtime; re-run the images command before submitting')
        budget=getattr(args,'executor_budget',38)
        executors=getattr(args,'executors',None) or (1 if args.size=='smoke' else 5 if analytics else 14)
        if not 1<=executors<=14:raise ValueError('Executor count must be between 1 and 14')
        if (args.size!='smoke' and budget==38 and c.get('machine_type')=='c4-highmem-16-lssd'
                and executors>2*int(c['nodes'])):
            raise ValueError('38 GiB executors fit at most two per C4 16-vCPU GKE node; use --executors 10 on five nodes, or explicitly select a different memory/node configuration')
        task_slots=getattr(args,'task_slots',6)
        # Keep each executor inside the selected pod budget, including off-heap memory.
        heap,overhead=(6,4) if args.engine=='comet' else (budget-6,6)
        offheap=budget-heap-overhead
        current=json.loads(self.kubectl('get','pods','-o','json'))
        if any(p['metadata']['name'].startswith('map-') and p['status']['phase'] in ['Pending','Running'] for p in current['items']):
            raise RuntimeError('A query driver is already active; collect it before proceeding')
        stamp=datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%d%H%M%S')
        name=f'map-{args.engine}-{args.size}-{stamp}'
        dest=STATE/name;dest.mkdir()
        image=json.loads((STATE/'images.json').read_text())[args.engine]
        props={'config.parent':'/opt/spark/bench/config/base.properties',
          'config.workload':'/opt/spark/bench/config/workloads/ocsf-200g-select.properties',
          'catalog.name':'bench','catalog.namespace':'events','catalog.table':'events_map_processmix_ps5_'+('1g_gke_v1' if args.size=='smoke' else '200g_v1'),
          'catalog.service':'none','catalog.uri':'http://iceberg-rest:8181','catalog.warehouse':'gs://'+c['bucket']+'/warehouse',
          'storage.backend':'gcs','gcs.projectId':c['project'],'validation.enabled':'false',
          'spark.shufflePartitions':'280','spark.executor.instances':str(executors),
          'spark.executor.cores':str(task_slots),'spark.executor.memory':f'{heap}g',
          'spark.executor.memoryOverhead':f'{overhead}g',
          'spark.driver.cores':'5','spark.driver.memory':'15g','spark.driver.memoryOverhead':'3g'}
        if offheap:
            props.update({'spark.conf.spark.memory.offHeap.enabled':'true',
                          'spark.conf.spark.memory.offHeap.size':f'{offheap}g'})
        if args.size=='smoke':props.update({'dataset.targetBytes':'1073741824','dataset.buckets':'2',
          'dataset.calibrationRows':'100','dataset.minBatches':'4','dataset.maxBatchRows':'10000','dataset.partitions':'6',
          'dataset.sizeTolerance':'0.15','spark.shufflePartitions':'12'})
        if analytics:
            props['config.workload']='/opt/spark/bench/config/workloads/ocsf-analytics-s.properties'
            del props['catalog.table'],props['catalog.namespace']
            props['spark.version']='4.1.4'
            props['validation.enabled']='true'
        properties=''.join(k+'='+v+'\n' for k,v in props.items())
        self.apply({'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':name+'-config'},'data':{'effective.properties':properties}})
        runtime_volumes,runtime_init=self.runtime(args.engine,name,extra_files)
        volumes=[{'name':'config','configMap':{'name':name+'-config'}},{'name':'work','emptyDir':{}},{'name':'spark-local-dir-1','emptyDir':{'sizeLimit':'50Gi'}}]
        mounts=[{'name':'config','mountPath':'/config'},{'name':'work','mountPath':'/work'},{'name':'spark-local-dir-1','mountPath':'/data/local'}]
        volumes.extend(runtime_volumes)
        mounts.append({'name':'benchmark-runtime','mountPath':'/opt/spark/bench'})
        conf={'spark.kubernetes.namespace':NS,'spark.kubernetes.container.image':image,
          'spark.kubernetes.authenticate.driver.serviceAccountName':'spark-bench','spark.kubernetes.authenticate.executor.serviceAccountName':'spark-bench',
          'spark.kubernetes.driver.pod.name':name,'spark.driver.bindAddress':'0.0.0.0','spark.driver.port':'7078',
          'spark.blockManager.port':'7079','spark.executor.extraClassPath':'/opt/spark/bench/jars/*:/opt/spark/bench/spark-bench-jobs.jar','spark.driver.memoryOverhead':'3g','spark.driver.cores':'5',
          'spark.executor.instances':str(executors),'spark.executor.memoryOverhead':props['spark.executor.memoryOverhead'],
          'spark.kubernetes.executor.request.cores':'5','spark.kubernetes.executor.limit.cores':'5',
          'spark.kubernetes.executor.podTemplateFile':'/opt/spark/bench/executor-template.json',
          'spark.kubernetes.executor.node.selector.cloud.google.com/gke-nodepool':'benchmark',
          'spark.kubernetes.executor.volumes.emptyDir.spark-local-dir-1.mount.path':'/data/local',
          'spark.kubernetes.executor.volumes.emptyDir.spark-local-dir-1.options.sizeLimit':'200Gi',
          'spark.sql.extensions':'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
          'spark.sql.catalog.bench':'org.apache.iceberg.spark.SparkCatalog','spark.sql.catalog.bench.type':'rest',
          'spark.sql.catalog.bench.uri':'http://iceberg-rest:8181','spark.sql.catalog.bench.warehouse':'gs://'+c['bucket']+'/warehouse',
          'spark.sql.catalog.bench.io-impl':'org.apache.iceberg.gcp.gcs.GCSFileIO','spark.sql.catalog.bench.gcs.project-id':c['project'],
          'spark.hadoop.fs.gs.impl':'com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem',
          'spark.hadoop.fs.AbstractFileSystem.gs.impl':'com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS',
          'spark.hadoop.fs.gs.auth.type':'COMPUTE_ENGINE','spark.sql.session.timeZone':'UTC',
          'spark.sql.shuffle.partitions':'12' if args.size=='smoke' else '280','spark.sql.adaptive.enabled':'true','spark.dynamicAllocation.enabled':'false',
          'spark.sql.iceberg.vectorization.enabled':'true','spark.sql.parquet.compression.codec':'zstd',
          'spark.io.compression.codec':'zstd','spark.shuffle.compress':'true','spark.shuffle.spill.compress':'true',
          'spark.eventLog.enabled':'true','spark.eventLog.dir':'file:///work/events',
          'spark.eventLog.compress':'true','spark.eventLog.compression.codec':'zstd','spark.eventLog.rolling.enabled':'true',
          'spark.sql.ui.retainedExecutions':'200','spark.ui.retainedStages':'500','spark.sql.catalog.bench.http-client.apache.max-connections':'200'}
        # Wide MAP Parquet writers can exhaust heap with six concurrent tasks.
        # Preparation is outside query timings; retain six slots for query jobs.
        if args.size!='smoke' and args.phase=='prepare':conf['spark.task.cpus']='3'
        if analytics:
            conf.update({'spark.sql.sources.v2.bucketing.enabled':'true',
                         'spark.sql.sources.v2.bucketing.pushPartValues.enabled':'true',
                         'spark.sql.iceberg.planning.preserve-data-grouping':'true',
                         'spark.sql.adaptive.enabled':'false', 'spark.sql.debug.maxToStringFields':'512',
                         'spark.sql.iceberg.vectorization.enabled':'false'})
        if args.engine=='comet':conf.update({'spark.plugins':'org.apache.spark.CometPlugin',
          'spark.shuffle.manager':'org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager',
          'spark.comet.expression.RLike.enabled':'true','spark.comet.expression.RLike.allowIncompatible':'true',
          'spark.comet.enabled':'true','spark.comet.scan.icebergNative.enabled':'true','spark.comet.explain.fallback.enabled':'true',
          'spark.comet.scan.icebergNative.dataFileConcurrencyLimit':'2','spark.memory.offHeap.enabled':'true','spark.memory.offHeap.size':f'{offheap}g',
          'spark.comet.shuffle.compression.codec':'zstd','spark.comet.exec.spill.compression.codec':'zstd'})
        command=['--driver-class-path','/opt/spark/bench/jars/*:/opt/spark/bench/spark-bench-jobs.jar','--master','k8s://https://kubernetes.default.svc:443','--deploy-mode','client','--name',name,
                 '--driver-memory','15g','--executor-memory',props['spark.executor.memory'],
                 '--executor-cores',str(task_slots),'--jars','/opt/spark/bench/spark-bench-jobs.jar']
        for k,v in conf.items():command+=['--conf',k+'='+v]
        uri='gs://'+c['bucket']+'/query-results/'+name
        script='run-analytics-gke.py' if analytics else 'run-map-select.py'
        command+=['/opt/spark/bench/'+script,'--properties','/config/effective.properties','--output','/work/results',
                  '--results-uri',uri,'--phase',args.phase,'--engine',args.engine]
        command+=['--warmups',str(getattr(args,'warmups',1)),'--repetitions',str(getattr(args,'repetitions',2))]
        if analytics and getattr(args,'short_query_seconds',None) is not None:
            command+=['--short-query-seconds',str(args.short_query_seconds)]
        if analytics and getattr(args,'short_repetitions',None) is not None:
            command+=['--short-repetitions',str(args.short_repetitions)]
        if getattr(args,'query_ids',None):command+=['--query-ids',args.query_ids]
        if getattr(args,'expected_snapshot',None):command+=['--expected-snapshot',str(args.expected_snapshot)]
        if getattr(args,'drop_smoke',False):command+=['--drop-smoke']
        if args.reference:
            reference=args.reference
            files={p.name:p.read_text() for p in reference.iterdir() if p.name in ['status.json','table-state.json','query-validation.json','key-selection.json','late-filter-selection.json','zero-match-selection.json','powershell-hunt-selection.json','query-suite.json','regex-rules.json','powershell-hunt.json'] or p.name.endswith('-map.sql')}
            required=['status.json','table-state.json','query-validation.json','query-suite.json','zero-match-selection.json']
            if getattr(args,'query_ids',None)!='Q15':
                required+=['key-selection.json','late-filter-selection.json','powershell-hunt-selection.json','regex-rules.json','powershell-hunt.json']
            if not all(k in files for k in required):raise RuntimeError('Incomplete reference directory')
            self.apply({'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':name+'-reference'},'data':files})
            volumes.append({'name':'reference','configMap':{'name':name+'-reference'}})
            mounts.append({'name':'reference','mountPath':'/reference','readOnly':True});command+=['--reference-run','/reference']
        pod={'apiVersion':'v1','kind':'Pod','metadata':{'name':name,'labels':{'app':name,'spark-role':'driver'}},
          'spec':{'tolerations':[{'key':'kubernetes.io/arch','operator':'Equal','value':'arm64','effect':'NoSchedule'}],'serviceAccountName':'spark-bench','restartPolicy':'Never','nodeSelector':{'cloud.google.com/gke-nodepool':'benchmark'},
          'affinity':{'podAffinity':{'requiredDuringSchedulingIgnoredDuringExecution':[{'labelSelector':{'matchLabels':{'app':'iceberg-rest'}},'topologyKey':'kubernetes.io/hostname'}]}},
          'securityContext':{'runAsUser':185,'runAsGroup':185,'fsGroup':185},'initContainers':[runtime_init],'containers':[{'name':'driver','image':image,
          'command':['/bin/bash','-c','mkdir -p /work/events\nexec /opt/spark/bin/spark-submit --conf "spark.driver.host=$SPARK_DRIVER_POD_IP" "$@"','spark-submit',*command],
          'env':[{'name':'SPARK_DRIVER_POD_IP','valueFrom':{'fieldRef':{'fieldPath':'status.podIP'}}},{'name':'SPARK_LOCAL_DIRS','value':'/data/local'}],
          'resources':{'requests':{'cpu':'5','memory':'18Gi','ephemeral-storage':'10Gi'},'limits':{'cpu':'5','memory':'18Gi','ephemeral-storage':'50Gi'}},
          'volumeMounts':mounts}], 'volumes':volumes}}
        write(dest/'driver-pod.json',pod);(dest/'submission.properties').write_text(properties)
        write(dest/'run.json',dict(pod=name,resultsUri=uri,engine=args.engine,size=args.size,phase=args.phase,context=self.context,submittedAt=datetime.datetime.now(datetime.timezone.utc).isoformat()))
        self.apply(pod);write(STATE/'latest.json',dict(directory=str(dest),pod=name,resultsUri=uri))
        print('Submitted',name,'Results:',uri,flush=True)

    def watch(self):
        latest=json.loads((STATE/'latest.json').read_text());dest=Path(latest['directory']);name=latest['pod']
        if (dest/'utilization/summary.json').exists():raise RuntimeError('Metrics already collected; refusing to overwrite the previous samples')
        stop=dest/'monitor.stop';stop.unlink(missing_ok=True)
        with (dest/'monitor.log').open('w') as log:
            monitor_args=['python3',str(ROOT/'scripts/monitoring/monitor-utilization.py'),'--context',self.context,
              '--namespace',NS,'--output',str(dest/'utilization'),'--interval','10','--stop-file',str(stop)]
            if getattr(self.args,'io_counters',False):monitor_args+=['--detailed','true']
            monitor=subprocess.Popen(monitor_args,stdout=log,stderr=subprocess.STDOUT)
        try:
            while True:
                pod=json.loads(self.kubectl('get','pod',name,'-o','json'))
                write(dest/'pod-status.json',pod)
                phase=pod['status']['phase']
                try:(dest/'driver.log').write_text(self.kubectl('logs',name))
                except subprocess.CalledProcessError:pass
                if phase in ['Succeeded','Failed']:
                    print(name,phase,flush=True);break
                print(name,phase,flush=True);time.sleep(15)
        finally:
            stop.touch()
            try:monitor.wait(timeout=45)
            except subprocess.TimeoutExpired:monitor.terminate();monitor.wait(timeout=10)
        # Driver reports are durable in GCS; kubectl cp cannot execute in a terminated container.
        run(['gcloud','storage','rsync','--recursive',latest['resultsUri'],dest/'results'])
        result=dest/'results/status.json'
        if phase!='Succeeded' or not result.exists() or json.loads(result.read_text()).get('status')!='success':
            raise RuntimeError('Job failed; inspect retained driver log and event logs')
        write(dest/'collection-window.json',dict(finishedAt=datetime.datetime.now(datetime.timezone.utc).isoformat()))
        print('Collected',dest,flush=True)


def main():
    from analytics_timing import add_sampling_options, sampling_policy
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['images','bootstrap','submit','watch'])
    p.add_argument('--connection',type=Path,required=True)
    p.add_argument('--engine',choices=['oss','comet'],default='oss')
    p.add_argument('--size',choices=['smoke','full','analytics-s'],default='smoke')
    p.add_argument('--prepared',type=Path,help='Exact prepared.json from a completed analytics-s preparation')
    p.add_argument('--phase',choices=['prepare','queries','all','retain-sorted','regex-probe'],default='all')
    p.add_argument('--expected-snapshot',type=int,help='Required current sorted snapshot for destructive history retention')
    p.add_argument('--drop-smoke',action='store_true',help='Also purge the dedicated 1 GiB GKE smoke table during retain-sorted')
    p.add_argument('--io-counters',action='store_true',help='Opt in to lightweight cAdvisor/node-exporter CPU, throttling, network and disk counters; no profiling')
    p.add_argument('--reference',type=Path)
    p.add_argument('--task-slots',type=int,choices=[6,8,10],default=6)
    p.add_argument('--query-ids',help='Comma-separated query IDs; use a reference to reuse parameters')
    p.add_argument('--warmups',type=int,choices=[0,1],default=1)
    p.add_argument('--repetitions',type=int,choices=range(1,11),default=2)
    add_sampling_options(p)
    p.add_argument('--executors',type=int,help='Explicit preparation/query executor count; defaults to 1 smoke / 14 full')
    p.add_argument('--executor-budget',type=int,choices=[36,38],default=38,help='Total executor container GiB; 36 fits three pods per C4 16-vCPU GKE node')
    args=p.parse_args()
    if args.short_query_seconds is not None or args.short_repetitions is not None:
        if (args.action, args.size, args.phase) != ('submit', 'analytics-s', 'queries'):
            p.error('Short-query sampling is available for analytics-s query submissions')
        try:
            sampling_policy(args, True)
        except ValueError as exc:
            p.error(str(exc))
    g=Gke(args);getattr(g,args.action)()


if __name__=='__main__':main()
