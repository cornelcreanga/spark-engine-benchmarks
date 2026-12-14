#!/usr/bin/env python3
"""Opt-in local Docker test: real Spark/Trino execution and all 15 output hashes.

No cloud access. Builds the application JAR, starts disposable local containers,
and checks dialect/result consumption on a tiny in-memory fixture, not GCS I/O.
"""
import argparse
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name,path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--spark-image',default='apache/spark:4.1.4')
    parser.add_argument('--output',type=Path,default=ROOT/'build/trino-integration')
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True,exist_ok=False)
    gke = load('trino_gke',ROOT/'scripts/benchmarks/gke-trino-select.py')
    fixture = load('trino_fixture',Path(__file__).with_name('trino-fixtures.py'))
    reference = args.output/'reference'
    fixture.reference(reference)
    (args.output/'input.json').write_text(json.dumps(dict(columns=fixture.COLUMNS,rows=fixture.ROWS,attributes=fixture.ATTRIBUTES)))
    subprocess.run(['./gradlew',':jobs-spark40:jar'],check=True,cwd=ROOT)
    shutil.copyfile(ROOT/'jobs/spark40/build/libs/spark-bench-jobs-spark40.jar',args.output/'jobs.jar')
    # This script runs in the disposable Spark container. Its sink is production's
    # QueryMetrics.consume, so the hash comparison covers Java Timestamp strings,
    # UTF-8 byte lengths, NULLs, booleans and canonical MAP JSON rather than a mock.
    (args.output/'spark.py').write_text('''import json
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType,StructField,StringType,LongType,BooleanType,TimestampType,MapType
spark=SparkSession.builder.appName('trino-integration').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','2').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
root=Path('/fixture'); data=json.loads((root/'input.json').read_text())
types={'string':StringType(),'long':LongType(),'boolean':BooleanType(),'timestamp':TimestampType()}
schema=StructType([StructField(n,types[t],True) for n,t in data['columns']]+[StructField('attributes',MapType(StringType(),StringType(),True),True)])
rows=[]
for source in data['rows']:
    source[1]=datetime.fromisoformat(source[1]); rows.append(source+[data['attributes']])
spark.createDataFrame(rows,schema).createOrReplaceTempView('fixture')
records=[]
for query in json.loads((root/'reference/query-suite.json').read_text()):
    sql=(root/('reference/'+query['id']+'-map.sql')).read_text().replace('bench.events.fixture VERSION AS OF 123','fixture')
    result=json.loads(spark._jvm.dev.sparkbench.benchmarks.QueryMetrics.consume(spark.sql(sql)._jdf))
    records.append(dict(query=query['id'],table='map',fingerprint=result['fingerprint']))
    print('SPARK',query['id'],result['fingerprint'],flush=True)
(root/'reference/query-validation.json').write_text(json.dumps(records))
spark.stop()
''')
    # The fixture directory is writable by the non-root Spark image user.
    for path in [args.output,reference]:
        path.chmod(0o777)
    for path in reference.iterdir():
        path.chmod(0o666)
    with (args.output/'spark.log').open('w') as stream:
        subprocess.run(['docker','run','--rm','--cpus=3','--memory=4g','-v',str(args.output)+':/fixture',
            args.spark_image,'/opt/spark/bin/spark-submit','--master','local[3]','--driver-memory','2g',
            '--jars','/fixture/jobs.jar','/fixture/spark.py'],stdout=stream,stderr=subprocess.STDOUT,check=True)
    runtime = json.loads((ROOT/'config/engines/trino.json').read_text())
    config = gke.role_config(runtime,{'project':'example-project','bucket':'example-bucket'},'coordinator',8,6)
    config['config.properties'] = config['config.properties'].replace('discovery.uri=http://trino-bench:8080','discovery.uri=http://localhost:8080').replace('node-scheduler.include-coordinator=false','node-scheduler.include-coordinator=true').replace('query.max-memory-per-node=4GB','query.max-memory-per-node=512MB').replace('memory.heap-headroom-per-node=4GB','memory.heap-headroom-per-node=512MB')
    config['jvm.config'] = config['jvm.config'].replace('-Xmx15G','-Xmx2G')
    etc = args.output/'etc'
    (etc/'catalog').mkdir(parents=True)
    for name,value in config.items():
        (etc/('catalog/bench.properties' if name=='bench.properties' else name)).write_text(value)
    (etc/'catalog/memory.properties').write_text('connector.name=memory\n')
    name = 'sparkbench-trino-test-'+uuid.uuid4().hex[:8]
    try:
        subprocess.run(['docker','run','--name',name,'-d','--cpus=3','--memory=3g','-p','127.0.0.1::8080',
                        '-v',str(etc)+':/etc/trino:ro',runtime['image']],check=True,stdout=subprocess.DEVNULL)
        port = subprocess.check_output(['docker','port',name,'8080'],text=True).strip().rsplit(':',1)[1]
        client = gke.trino.Client('http://127.0.0.1:'+port)
        deadline = time.monotonic()+120
        while True:
            try:
                client.execute('SELECT 1')
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(2)
        kinds = {'string':'varchar','long':'bigint','boolean':'boolean','timestamp':'timestamp(6) with time zone'}
        client.execute('CREATE SCHEMA memory.events')
        client.execute('CREATE TABLE memory.events.fixture ('+','.join(gke.trino.ident(n)+' '+kinds[t] for n,t in fixture.COLUMNS)+',attributes map(varchar,varchar))')
        def value(v,kind):
            if v is None:
                return 'NULL'
            if kind == 'boolean':
                return str(v).lower()
            if kind == 'long':
                return str(v)
            return ('TIMESTAMP ' if kind=='timestamp' else '')+gke.trino.literal(v+' UTC' if kind=='timestamp' else v)
        attrs = 'MAP(ARRAY['+','.join(gke.trino.literal(k) for k in fixture.ATTRIBUTES)+'],ARRAY['+','.join('NULL' if v is None else gke.trino.literal(v) for v in fixture.ATTRIBUTES.values())+'])'
        client.execute('INSERT INTO memory.events.fixture VALUES '+','.join('('+','.join(value(v,t) for v,(_,t) in zip(row,fixture.COLUMNS))+','+attrs+')' for row in fixture.ROWS))
        _,_,queries = gke.trino.load_reference(reference)
        results = []
        for query in queries:
            sql = query['sql'].replace('bench . events . fixture FOR VERSION AS OF 123','memory.events.fixture')
            measured = gke.trino.fingerprint_sql(sql,client.describe(sql))
            (args.output/(query['id']+'-sink.sql')).write_text(measured)
            execution = client.execute(measured)
            gke.trino.write(args.output/(query['id']+'-query.json'),client.request('GET','/v1/query/'+execution['id']))
            actual = gke.trino.fingerprint(execution['rows'][0])
            result = dict(query=query['id'],fingerprint=actual,expected=query['expected'],match=actual==query['expected'])
            results.append(result)
            gke.trino.write(args.output/'results.json',results)
            if not result['match']:
                raise AssertionError('Fingerprint differs: '+str(result))
            print('TRINO',query['id'],'matches Spark',flush=True)
        # Empty output and the full regex corpus exercise edge cases even if the
        # table has no matching rows for a particular suite query.
        empty = gke.trino.fingerprint_sql('SELECT CAST(NULL AS varchar) WHERE false',['varchar'])
        assert gke.trino.fingerprint(client.execute(empty)['rows'][0]) == ['0','0','0']
        rules = json.loads((ROOT/'sql/select/regex-rules.json').read_text())
        rules += [json.loads((ROOT/'sql/select/powershell-hunt.json').read_text())]
        for rule in rules:
            row = client.execute('SELECT regexp_like('+gke.trino.literal(rule['positive'])+','+gke.trino.literal(rule['pattern'])+'),regexp_like('+gke.trino.literal(rule['negative'])+','+gke.trino.literal(rule['pattern'])+')')['rows'][0]
            assert row == [True,False],rule['name']
        print('All 15 SQL/hash comparisons, empty output and 26 RE2J fixtures passed.')
    finally:
        with (args.output/'trino.log').open('w') as stream:
            subprocess.run(['docker','logs',name],stdout=stream,stderr=subprocess.STDOUT)
        subprocess.run(['docker','rm','-f',name],check=True,stdout=subprocess.DEVNULL)


if __name__ == '__main__':
    main()
