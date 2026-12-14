#!/usr/bin/env python3
"""Checkpointed file-source Structured Streaming -> Iceberg v3 MERGE/DV smoke."""
import argparse
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import shutil
import statistics
import threading
import time

from cdc_model import Reference


def save(path, value):
    path.parent.mkdir(parents=True,exist_ok=True)
    temp = path.with_suffix(path.suffix+'.tmp')
    temp.write_text(json.dumps(value,indent=2,default=str)+'\n')
    temp.replace(path)


def append(path, value):
    with path.open('a') as stream:
        stream.write(json.dumps(value,default=str)+'\n')


def checksum(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        while chunk := stream.read(1024*1024):
            digest.update(chunk)
    return digest.hexdigest()


def ident(value):
    return '`'+value.replace('`','``')+'`'


def schedule_origin(path, now):
    if path.exists():
        return float(json.loads(path.read_text())['epochSeconds'])
    save(path,dict(epochSeconds=now))
    return now


class Experiment:
    def __init__(self, args):
        from pyspark.sql import SparkSession
        self.args = args
        self.root = args.output.resolve()
        self.spark = SparkSession.builder.appName('ocsf-structured-streaming-cdc').getOrCreate()
        self.spark.sparkContext.setLogLevel('WARN')
        self.jvm = self.spark._jvm
        iceberg = str(self.jvm.org.apache.iceberg.IcebergBuild.version())
        if self.spark.version != '4.1.4' or iceberg != '1.12.0':
            raise RuntimeError('This local workload pins Spark 4.1.4 and Iceberg 1.12.0')
        self.c = self.jvm.dev.sparkbench.core.Config.load(self.jvm.java.io.File(str(args.properties)).toPath())
        self.c.validateWorkload()
        self.source = str(self.c.table())
        self.table = 'bench.events.cdc_events'
        self.records = self.root/'attempts.jsonl'
        self.completed = set()
        self.producer_error = None
        self.stop_producer = threading.Event()
        self.payload_schema = None
        self.sql = self.spark.sql

    def frame(self, table=None):
        from pyspark.sql import functions as F
        frame = self.spark.table(table or self.table)
        return frame.withColumn('attributes',F.to_json(F.map_from_entries(F.array_sort(F.map_entries('attributes')))))

    def fingerprint(self, frame):
        return json.loads(self.jvm.dev.sparkbench.benchmarks.QueryMetrics.consume(frame._jdf))['fingerprint']

    def snapshot(self):
        table = self.jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(self.spark._jsparkSession,self.table)
        table.refresh()
        return int(table.currentSnapshot().snapshotId())

    def files(self):
        # foreachBatch can use a different Spark session/catalog cache. Refresh
        # before reading and pin metadata to the committed snapshot we report.
        snapshot = self.snapshot()
        self.spark.catalog.refreshTable(self.table+'.files')
        rows = [r.asDict() for r in self.sql('SELECT content,file_path,file_format,file_size_in_bytes,'
             'record_count,referenced_data_file,content_size_in_bytes FROM '+self.table+
             '.files VERSION AS OF '+str(snapshot)).collect()]
        data = [r for r in rows if r['content']==0]
        dvs = [r for r in rows if r['file_format']=='PUFFIN']
        if any(r['content'] != 0 and r['file_format'] != 'PUFFIN' for r in rows):
            raise RuntimeError('Expected v3 deletion vectors, found legacy delete files')
        references = [r['referenced_data_file'] for r in dvs]
        if None in references or len(set(references)) != len(references):
            raise RuntimeError('Invalid/multiple active DVs for a data file')
        containers = {r['file_path']:r['file_size_in_bytes'] for r in dvs}
        return dict(snapshot=snapshot,dataFiles=len(data),dataBytes=sum(r['file_size_in_bytes'] for r in data),
                    physicalDataRows=sum(r['record_count'] for r in data),dvCount=len(dvs),
                    dvDeletedPositions=sum(r['record_count'] for r in dvs),
                    dvBlobBytes=sum(r['content_size_in_bytes'] or 0 for r in dvs),
                    puffinFiles=len(containers),puffinBytes=sum(containers.values()),files=rows)

    def envelope_schema(self):
        from pyspark.sql.types import StructType,StructField,StringType,LongType,TimestampType
        payload = self.spark.table(self.source).schema
        return StructType([StructField('op',StringType(),False),StructField('eventid',StringType(),False),
            StructField('source_version',LongType(),False),StructField('source_batch',LongType(),False),
            StructField('source_committed_at',TimestampType(),False),StructField('after',payload,True)])

    def prepare(self):
        from pyspark.sql import DataFrame,functions as F
        from pyspark.sql.types import StructType
        if (self.root/'prepared.json').exists() or self.spark.catalog.tableExists(self.table):
            raise RuntimeError('Preparation never overwrites tables; use a new output directory')
        started = time.monotonic()
        self.jvm.dev.sparkbench.dataset.Generator.generate(self.spark._jsparkSession,self.c)
        payload = self.spark.table(self.source)
        self.payload_schema = payload.schema
        anchor = datetime(2026,1,1,13)
        ddl = payload._jdf.schema().toDDL()+', cdc_version BIGINT, cdc_updated_at TIMESTAMP'
        buckets = int(self.c.get('cdc.partitionBuckets'))
        self.sql(f"CREATE TABLE {self.table} ({ddl}) USING iceberg PARTITIONED BY (bucket({buckets},eventid)) "
                 "TBLPROPERTIES ('format-version'='3','write.merge.mode'='merge-on-read',"
                 "'write.update.mode'='merge-on-read','write.delete.mode'='merge-on-read',"
                 "'write.merge.isolation-level'='serializable','write.update.isolation-level'='serializable',"
                 "'write.delete.isolation-level'='serializable','write.distribution-mode'='range',"
                 "'write.parquet.compression-codec'='zstd','write.parquet.compression-level'='3',"
                 f"'write.target-file-size-bytes'='{self.c.get('cdc.fileBytes')}','gc.enabled'='false')")
        self.sql(f'ALTER TABLE {self.table} WRITE ORDERED BY cid ASC NULLS FIRST,eventtype ASC NULLS FIRST')
        payload.withColumn('cdc_version',F.lit(0).cast('long')).withColumn('cdc_updated_at',F.lit(anchor)).writeTo(self.table).append()
        self.sql(f'ALTER TABLE {self.table} CREATE TAG cdc_baseline AS OF VERSION {self.snapshot()}')
        if payload.filter('eventid IS NULL').limit(1).count() or payload.groupBy('eventid').count().filter('count<>1').limit(1).count():
            raise RuntimeError('Baseline IDs are not unique and non-null')
        base_fp = self.fingerprint(self.frame())
        indexed = [r.asDict(recursive=True) for r in self.spark.table(self.table)
                   .orderBy(F.xxhash64('eventid')).limit(self.args.key_pool).collect()]
        if len(indexed) < self.args.changes:
            raise RuntimeError('Mutation pool is too small')
        self.spark.createDataFrame([(r['eventid'],r['cid'],r['eventtype']) for r in indexed],
                                   'eventid string,cid string,eventtype string').write.mode('error').parquet(str(self.root/'key-index'))
        columns = self.spark.table(self.table).columns
        oracle = Reference(columns,base_fp,indexed)
        source_snapshot = int(self.sql(f"SELECT snapshot_id FROM {self.source}.refs WHERE name='benchmark_input'").first()[0])
        generated = int(self.jvm.dev.sparkbench.dataset.Generator.generatedIndices(self.spark._jsparkSession,self.c,source_snapshot))
        versions = 0
        batch_specs = []
        counts = operation_counts(self.args.changes)
        for batch in range(self.args.batches):
            changes = []
            committed = anchor+timedelta(minutes=batch+1)
            # Real generator rows, from a disjoint session-index range; global hash
            # ordering makes the bounded smoke's selection repeatable across tasks.
            events = self.jvm.dev.sparkbench.dataset.CalibratedEvents(self.c)
            encoder = self.jvm.org.apache.spark.sql.Encoders.row(self.jvm.dev.sparkbench.dataset.EventTable.generationSchema(self.c))
            generated_frame = self.spark.range(generated,generated+counts['I'],1,5)._jdf.mapPartitions(events,encoder)
            new_rows = DataFrame(generated_frame,self.spark).drop('_bucket').orderBy(F.xxhash64('eventid')).limit(counts['I']).collect()
            generated += counts['I']
            if len(new_rows) != counts['I']:
                raise RuntimeError('Generator produced insufficient insert rows')
            for index,row in enumerate(new_rows):
                after = row.asDict(recursive=True)
                occurred = committed-timedelta(seconds=index%60)-timedelta(minutes=10 if index%10==0 else 0)
                after['eventtime'] = occurred
                after['time'] = int(occurred.replace(tzinfo=timezone.utc).timestamp()*1000)
                if after.get('time_dt') is not None:
                    after['time_dt'] = occurred.isoformat()+'Z'
                versions += 1
                if after['eventid'] in oracle.versions:
                    raise RuntimeError('Insert collides with existing ID')
                changes.append(dict(op='I',eventid=after['eventid'],source_version=versions,
                                    source_batch=batch,source_committed_at=committed,after=after))
            # Deterministic known-key selection, including previously inserted keys.
            available = sorted(oracle.rows,key=lambda key:hashlib.sha256(f'{batch}:{key}'.encode()).digest())
            for index,key in enumerate(available[:counts['U']+counts['D']]):
                op = 'U' if index < counts['U'] else 'D'
                after = copy.deepcopy(oracle.rows[key]) if op == 'U' else None
                if after:
                    after.pop('cdc_version');after.pop('cdc_updated_at')
                    if index%10 < 6 or index%10 == 9:
                        after['severity_id'] = (int(after.get('severity_id') or 0)%6)+1
                    if index%10 >= 6:
                        key_name = 'metadata.reporter.org.uid'
                        attributes = dict(after.get('attributes') or {})
                        if index%3 == 0:
                            attributes.pop(key_name,None)
                        else:
                            attributes[key_name] = f'cdc-org-{batch}-{index}'
                        after['attributes'] = attributes
                versions += 1
                changes.append(dict(op=op,eventid=key,source_version=versions,source_batch=batch,
                                    source_committed_at=committed,after=after))
            # Earlier versions and exact duplicates test the real sink's reducer.
            update = next(c for c in changes if c['op']=='U')
            earlier = copy.deepcopy(update)
            earlier['source_version'] -= 1
            earlier['after']['severity_id'] = 1
            raw = changes+[earlier]+copy.deepcopy(changes[:max(1,self.args.changes//20)])
            oracle.apply(raw)
            temp = self.root/'staging'/f'batch-{batch:06}'
            self.spark.createDataFrame(raw,self.envelope_schema()).coalesce(1).write.mode('error').option('compression','zstd').parquet(str(temp))
            path = next(temp.glob('part-*.parquet'))
            dest = self.root/'batches'/f'batch-{batch:06}.parquet'
            dest.parent.mkdir(exist_ok=True)
            shutil.move(path,dest)
            shutil.rmtree(temp)
            batch_specs.append(dict(batch=batch,path=dest.name,sha256=checksum(dest),bytes=dest.stat().st_size,
                                    envelopes=len(raw),operations=counts,expected=oracle.fingerprint()))
            print(f'PREPARED_CDC_BATCH {batch} envelopes={len(raw)}',flush=True)
        # Exact expected changed-key state, in addition to independent full-table
        # hash deltas. Unchanged rows stay represented in the baseline fingerprint.
        target_schema = self.spark.table(self.table).schema
        expected = [oracle.rows[key] for key in sorted(oracle.touched) if key in oracle.rows]
        self.spark.createDataFrame(expected,target_schema).write.mode('error').parquet(str(self.root/'expected-live'))
        save(self.root/'expected-deleted.json',sorted(key for key in oracle.touched if key not in oracle.rows))
        save(self.root/'prepared.json',dict(schema=self.envelope_schema().jsonValue(),columns=columns,
            baselineFingerprint=base_fp,baselineFiles=self.files(),baselineSnapshot=self.snapshot(),
            sourceSnapshot=source_snapshot,sourceGeneratorFingerprint=str(self.jvm.dev.sparkbench.dataset.Generator.inputFingerprint(self.c)),
            baselineBytesTarget=int(self.c.get('dataset.targetBytes')),batches=batch_specs,expected=oracle.fingerprint(),
            prepareSeconds=time.monotonic()-started,logicalSourceIntervalSeconds=60,
            limitations='Local bounded key pool, synthetic distribution; file source, no Kafka/debezium. '
                        'Not the proposal full-scale recent-event-weighted producer.'))

    def merge_sql(self):
        columns = self.spark.table(self.source).columns
        assignments = ','.join('t.'+ident(c)+'=s.after.'+ident(c) for c in columns)
        target = ','.join(map(ident,columns+['cdc_version','cdc_updated_at']))
        values = ','.join('s.after.'+ident(c) for c in columns)+',s.source_version,s.source_committed_at'
        return (f'MERGE INTO {self.table} t USING cdc_batch s ON t.eventid=s.eventid '
            "WHEN MATCHED AND s.source_version>t.cdc_version AND s.op='D' THEN DELETE "
            "WHEN MATCHED AND s.source_version>t.cdc_version AND s.op IN ('I','U') THEN UPDATE SET "
            +assignments+',t.cdc_version=s.source_version,t.cdc_updated_at=s.source_committed_at '
            +"WHEN NOT MATCHED AND s.op='I' THEN INSERT ("+target+') VALUES ('+values+')')

    def apply_batch(self, frame, batch_id):
        from pyspark import StorageLevel
        from pyspark.sql import functions as F,Window
        metrics = self.jvm.dev.sparkbench.benchmarks.QueryMetrics(self.spark._jsparkSession)
        start = time.monotonic()
        started = datetime.now(timezone.utc).isoformat()
        frame = frame.persist(StorageLevel.MEMORY_AND_DISK)
        source_batch = None
        record = dict(batchId=batch_id,start=started,status='failed')
        reduced = None
        try:
            total = frame.count()
            record['inputEnvelopes'] = total
            if total == 0:
                return
            ids = [r[0] for r in frame.select('source_batch').distinct().collect()]
            if len(ids) != 1:
                raise RuntimeError('Exactly one source batch/file per microbatch is required')
            source_batch = int(ids[0])
            history = [json.loads(line) for line in self.records.read_text().splitlines()] if self.records.exists() else []
            last = max((r.get('sourceBatch',-1) for r in history if r.get('committed')),default=-1)
            if source_batch < last or source_batch > last+1:
                raise RuntimeError('Source batches arrived out of order; replay must precede newer batches')
            canonical_payload = F.struct(*[F.col('after.'+ident(c)) if c!='attributes' else
                F.map_from_entries(F.array_sort(F.map_entries('after.attributes'))).alias('attributes')
                for c in self.spark.table(self.source).columns])
            signed = frame.withColumn('_signature',F.sha2(F.to_json(F.struct('op','source_committed_at',canonical_payload.alias('after')),
                          {'ignoreNullFields':'false'}),256))
            conflicts = signed.groupBy('eventid','source_version').agg(F.countDistinct('_signature').alias('variants')).filter('variants>1')
            if conflicts.limit(1).count():
                raise RuntimeError('Conflicting equal-version changes')
            if frame.filter("op NOT IN ('I','U','D') OR op IS NULL OR eventid IS NULL OR source_version<=0 "
                            "OR source_version IS NULL OR source_committed_at IS NULL "
                            "OR (op<>'D' AND (after IS NULL OR after.eventid IS NULL OR after.eventid<>eventid))").limit(1).count():
                raise RuntimeError('Invalid envelope')
            reduced = signed.withColumn('_rank',F.row_number().over(Window.partitionBy('eventid').orderBy(F.desc('source_version'))))\
                            .filter('_rank=1').drop('_rank','_signature').persist(StorageLevel.MEMORY_AND_DISK)
            counts = {r['op']:r['count'] for r in reduced.groupBy('op').count().collect()}
            if reduced.filter("op='U'").select('eventid').join(self.spark.table(self.table).select('eventid'),'eventid','left_anti').limit(1).count():
                raise RuntimeError('Unknown update key')
            reduced.createOrReplaceTempView('cdc_batch')
            result = reduced.sparkSession.sql(self.merge_sql())
            result.collect()
            duration = time.monotonic()-start
            record.update(committed=True,sourceBatch=source_batch,inputEnvelopes=total,distinctKeys=sum(counts.values()),
                          operations=counts,applySeconds=duration,committedAt=datetime.now(timezone.utc).isoformat(),
                          aqeInsideForeachBatch=reduced.sparkSession.conf.get('spark.sql.adaptive.enabled'),
                          mergePlan=result._jdf.queryExecution().executedPlan().toString())
        finally:
            record['taskMetrics'] = json.loads(metrics.finish())
            if reduced is not None:
                reduced.unpersist()
            frame.unpersist()
            if source_batch is not None:
                record['sourceBatch'] = source_batch
            if record.get('committed'):
                record['files'] = self.files()
                previous = next((r['files'] for r in reversed(history) if r.get('committed')),
                                json.loads((self.root/'prepared.json').read_text())['baselineFiles'])
                before = {r['file_path']:r for r in previous['files'] if r['content']==0}
                after = {r['file_path']:r for r in record['files']['files'] if r['content']==0}
                record['dataFilesAdded'] = len(after.keys()-before.keys())
                record['dataBytesAdded'] = sum(after[p]['file_size_in_bytes'] for p in after.keys()-before.keys())
                record['dataFilesRemoved'] = len(before.keys()-after.keys())
                record['dataBytesRemoved'] = sum(before[p]['file_size_in_bytes'] for p in before.keys()-after.keys())
                table = self.jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(self.spark._jsparkSession,self.table)
                snap = table.snapshot(record['files']['snapshot'])
                record['snapshotSummary'] = {str(e.getKey()):str(e.getValue()) for e in snap.summary().entrySet()}
                publication = json.loads((self.root/'publication.json').read_text())[str(source_batch)]
                record['queueDelaySeconds'] = max(0,datetime.fromisoformat(started).timestamp()-publication['availableAt'])
                record['availabilityToCommitSeconds'] = record['queueDelaySeconds']+record['applySeconds']
                record['sourcePublishLagSeconds'] = max(0,publication['availableAt']-publication['scheduledAt'])
                record['scheduledToCommitSeconds'] = record['sourcePublishLagSeconds']+record['availabilityToCommitSeconds']
                record['deadlineMet'] = record['scheduledToCommitSeconds'] <= self.args.trigger_seconds
                record['faultExperiment'] = source_batch == self.args.fail_batch
                marker = self.root/'injected-after-commit'
                if source_batch == self.args.fail_batch and not marker.exists():
                    marker.write_text(str(source_batch))
                    record['status'] = 'injected_after_commit'
                    append(self.records,record)
                    print('INJECTED_AFTER_COMMIT '+str(source_batch),flush=True)
                    raise RuntimeError('INJECTED_AFTER_COMMIT')
                record['status'] = 'success'
                self.completed.add(source_batch)
            if record.get('inputEnvelopes') != 0:
                append(self.records,record)
                print('CDC_BATCH '+json.dumps({k:v for k,v in record.items() if k not in ('mergePlan','files','taskMetrics')}),flush=True)

    def publish(self, batches):
        """Immutable replay files pre-copied; atomic renames on fixed deadlines."""
        try:
            origin = schedule_origin(self.root/'publication-origin.json',time.time())
            published = json.loads((self.root/'publication.json').read_text()) if (self.root/'publication.json').exists() else {}
            for batch in batches:
                destination = self.root/'incoming'/batch['path']
                if destination.exists():
                    continue
                deadline = origin+batch['batch']*self.args.trigger_seconds
                if self.stop_producer.wait(max(0,deadline-time.time())):
                    return
                published[str(batch['batch'])] = dict(scheduledAt=deadline,availableAt=time.time(),bytes=batch['bytes'])
                save(self.root/'publication.json',published)
                (self.root/'pending'/batch['path']).replace(destination)
                print('PUBLISHED_CDC_BATCH '+str(batch['batch']),flush=True)
        except BaseException as error:
            self.producer_error = error

    def stream(self):
        from pyspark.sql.types import StructType
        prepared = json.loads((self.root/'prepared.json').read_text())
        # Fail before touching the target when any immutable input has changed.
        for batch in prepared['batches']:
            if checksum(self.root/'batches'/batch['path']) != batch['sha256']:
                raise RuntimeError('CDC batch checksum changed')
            incoming = self.root/'incoming'/batch['path']
            if incoming.exists() and checksum(incoming) != batch['sha256']:
                raise RuntimeError('Published CDC batch checksum changed')
        for name in ['incoming','pending']:
            (self.root/name).mkdir(exist_ok=True)
        for batch in prepared['batches']:
            if not (self.root/'incoming'/batch['path']).exists():
                pending = self.root/'pending'/batch['path']
                shutil.copyfile(self.root/'batches'/batch['path'],pending)
                # Strictly increasing modification times establish file-source order,
                # including when several minute files accumulate in the backlog.
                import os
                os.utime(pending,(1700000000+batch['batch'],1700000000+batch['batch']))
        producer = threading.Thread(target=self.publish,args=(prepared['batches'],),daemon=True)
        producer.start()
        attempts, progress = 0, []
        deadline = time.monotonic()+self.args.timeout_seconds
        try:
            while True:
                attempts += 1
                stream = self.spark.readStream.schema(StructType.fromJson(prepared['schema'])).option('maxFilesPerTrigger',1)\
                    .option('latestFirst','false').parquet(str(self.root/'incoming'))
                query = stream.writeStream.queryName('ocsf_cdc').option('checkpointLocation',str(self.root/'checkpoint'))\
                    .trigger(processingTime=f'{self.args.trigger_seconds} seconds').foreachBatch(self.apply_batch).start()
                try:
                    while query.isActive:
                        if self.producer_error:
                            raise self.producer_error
                        if time.monotonic() > deadline:
                            raise TimeoutError('CDC stream did not drain before its runtime limit')
                        # A completed callback precedes Spark's checkpoint commit.
                        # Wait for the corresponding progress event before stopping.
                        if any(p.get('batchId',-1)>=len(prepared['batches'])-1 and p.get('numInputRows',0)>0 for p in query.recentProgress):
                            return
                        query.awaitTermination(1)
                    error = query.exception()
                    if error:
                        raise error
                    raise RuntimeError('Streaming query stopped before draining its input')
                except Exception as error:
                    if 'INJECTED_AFTER_COMMIT' not in str(error) or attempts > 1:
                        raise
                    print('RESTARTING_WITH_SAME_CHECKPOINT',flush=True)
                finally:
                    if query.isActive:
                        query.stop()
                    progress.append(dict(queryId=str(query.id),runId=str(query.runId),progress=query.recentProgress))
                    save(self.root/'streaming-progress.json',progress)
        finally:
            self.stop_producer.set()
            producer.join(timeout=5)

    def validate(self):
        from pyspark.sql import functions as F
        prepared = json.loads((self.root/'prepared.json').read_text())
        actual = self.fingerprint(self.frame())
        if actual != prepared['expected']:
            raise RuntimeError('Full table differs from independent CDC oracle: '+repr(actual))
        target = self.spark.table(self.table)
        if target.groupBy('eventid').count().filter('count<>1').limit(1).count():
            raise RuntimeError('Duplicate IDs after CDC')
        expected = self.spark.read.parquet(str(self.root/'expected-live'))
        expected_ids = expected.select('eventid')
        # Compare all projected values, canonicalizing MAPs for stable equality.
        def canonical(frame):
            return frame.withColumn('attributes',F.to_json(F.map_from_entries(F.array_sort(F.map_entries('attributes')))))
        observed = canonical(target.join(expected_ids,'eventid','left_semi')).select(*prepared['columns'])
        expected = canonical(expected).select(*prepared['columns'])
        if expected.exceptAll(observed).limit(1).count() or observed.exceptAll(expected).limit(1).count():
            raise RuntimeError('Changed-key exact state differs')
        deleted = json.loads((self.root/'expected-deleted.json').read_text())
        if deleted and target.filter(F.col('eventid').isin(deleted)).limit(1).count():
            raise RuntimeError('Deleted key reappeared')
        files = self.files()
        if files['dvCount']==0 or files['dvDeletedPositions']==0:
            raise RuntimeError('No real deletion vectors were produced')
        if files['physicalDataRows']-files['dvDeletedPositions'] != int(actual[0]):
            raise RuntimeError('Physical rows minus DV cardinality differs from live row count')
        records = [json.loads(line) for line in self.records.read_text().splitlines()]
        successful = [r for r in records if r['status']=='success']
        if {r['sourceBatch'] for r in successful} != set(range(len(prepared['batches']))):
            raise RuntimeError('Missing source batches')
        stable = [r for r in successful if not r['faultExperiment']]
        retries = len(records)-len(successful)
        summary = dict(status='success',engine='oss',sparkVersion=self.spark.version,icebergVersion='1.12.0',
            formatVersion=3,writeMode='merge-on-read',profiling=False,triggerSeconds=self.args.trigger_seconds,
            sourceBatches=len(prepared['batches']),sinkAttempts=len(records),postCommitRetries=retries,
            medianApplySeconds=statistics.median(r['applySeconds'] for r in stable) if stable else None,
            maxAvailabilityToCommitSeconds=max(r['availabilityToCommitSeconds'] for r in stable) if stable else None,
            maxScheduledToCommitSeconds=max(r['scheduledToCommitSeconds'] for r in stable) if stable else None,
            deadlineMisses=sum(not r['deadlineMet'] for r in stable),
            initialRows=prepared['baselineFingerprint'][0],finalRows=actual[0],fingerprint=actual,
            independentFingerprintMatched=True,exactChangedKeyComparison=True,noDuplicateIds=True,
            deletedKeysAbsent=True,finalFiles=files,baselineFiles=prepared['baselineFiles'],
            notes='Single local Spark JVM; diagnostic smoke, not cloud performance. Fault batch excluded from timing medians. '
                  'Input microbatch cached for deterministic multi-pass MERGE; target table is not cached. Validation excluded from apply timings.')
        save(self.root/'summary.json',summary)
        print('CDC_SUCCESS '+json.dumps({k:v for k,v in summary.items() if k not in ('finalFiles','baselineFiles')}),flush=True)


def operation_counts(changes):
    deletes = max(1,changes//1000)
    updates = max(1,changes*49//1000)
    return {'I':changes-updates-deletes,'U':updates,'D':deletes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--phase',choices=['prepare','run','all'],default='all')
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--properties',type=Path,required=True)
    parser.add_argument('--batches',type=int,default=4)
    parser.add_argument('--changes',type=int,default=500)
    parser.add_argument('--key-pool',type=int,default=1000)
    parser.add_argument('--trigger-seconds',type=int,default=60)
    parser.add_argument('--fail-batch',type=int,default=1)
    parser.add_argument('--timeout-seconds',type=int,default=1800)
    args = parser.parse_args()
    app = Experiment(args)
    try:
        if args.phase in ('prepare','all'):
            app.prepare()
        if args.phase in ('run','all'):
            if (args.output/'summary.json').exists():
                raise RuntimeError('Completed campaign is immutable; choose a fresh output directory')
            app.stream()
            app.validate()
    except BaseException as error:
        save(args.output/'failure.json',dict(error=str(error),phase=args.phase))
        raise
    finally:
        app.spark.stop()


if __name__ == '__main__':
    main()
