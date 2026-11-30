#!/usr/bin/env python3
"""Paired OCSF MAP/VARIANT experiment, submitted by minikube-prototype."""
import argparse
import hashlib
import json
import pathlib
import statistics
import re
import time
from datetime import datetime, timezone


def literal(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def ident(value):
    return "`" + value.replace("`", "``") + "`"


def variant_path(key):
    return "$['" + key.replace("\\", "\\\\").replace("'", "\\'") + "']"


def attr_expr(key, variant=False, sql_type="string"):
    if variant:
        return f"try_variant_get(attributes,{literal(variant_path(key))},{literal(sql_type)})"
    value = f"element_at(attributes,{literal(key)})"
    return value if sql_type == "string" else f"try_cast({value} AS {sql_type})"


class Experiment:
    def __init__(self, args):
        from pyspark.sql import SparkSession
        self.spark = SparkSession.builder.appName("map-variant-select").getOrCreate()
        self.spark.sparkContext.setLogLevel("WARN")
        self.args = args
        self.root = pathlib.Path(args.output)
        self.root.mkdir(parents=True, exist_ok=True)
        self.records = self.root / "executions.jsonl"
        self.jvm = self.spark._jvm
        self.c = self.jvm.dev.sparkbench.core.Config.load(
            self.jvm.java.io.File("/opt/spark/bench/config/deployments/minikube/prototype.properties").toPath())
        if args.target_bytes:
            self.c = getattr(self.c, "with")("dataset.targetBytes", str(args.target_bytes))
            # A separate tiny input table prevents a probe from contaminating the real input.
            self.c = getattr(self.c, "with")("catalog.table", "events_map_processmix_ps5_probe_v1")
            self.c = getattr(self.c, "with")("catalog.variantTable", "events_variant_processmix_ps5_probe_v1")
            self.c = getattr(self.c, "with")("dataset.sizeTolerance", "0.25")
            self.c = getattr(self.c, "with")("dataset.buckets", "2")
            self.c = getattr(self.c, "with")("dataset.calibrationRows", "2")
            self.c = getattr(self.c, "with")("dataset.minBatches", "2")
            self.c = getattr(self.c, "with")("dataset.partitions", "5")
        self.c.validateWorkload()
        self.map = str(self.c.table())
        self.variant = "bench.events." + str(self.jvm.dev.sparkbench.core.Config.identifier(self.c.get("catalog.variantTable")))
        self.spark.sql("CREATE NAMESPACE IF NOT EXISTS bench.events")
        if not self.spark.version.startswith("4.1.") or str(self.jvm.org.apache.iceberg.IcebergBuild.version()) != "1.12.0":
            raise RuntimeError("This experiment requires Spark 4.1 / Iceberg 1.12.0")
        self.jvm.dev.sparkbench.jobs.OcsfVariant.register(self.spark._jsparkSession)
        self.inference_rows = int(self.jvm.org.apache.iceberg.TableProperties.PARQUET_VARIANT_BUFFER_SIZE_DEFAULT)
        self.manifest = {"sparkVersion": self.spark.version, "icebergVersion": str(self.jvm.org.apache.iceberg.IcebergBuild.fullVersion()),
                         "tables": {"map": self.map, "variant": self.variant},
                         "targetMapBytes": int(self.c.number("dataset.targetBytes")),
                         "engine": args.engine,
                         "executor": {"instances": 1, "cores": int(self.spark.conf.get("spark.executor.cores")),
                                      "heap": self.spark.conf.get("spark.executor.memory"),
                                      "overhead": self.spark.conf.get("spark.executor.memoryOverhead"),
                                      "offHeap": self.spark.conf.get("spark.memory.offHeap.size", "0")},
                         "driver": {"cores": 2, "heapGiB": 4, "overheadGiB": 1},
                         "warmups": 1, "repetitions": 2, "profiling": False,
                         "variantConversion": "ocsf-native-v1: schema-driven native longs, doubles, booleans, arrays, objects and strings",
                         "inferenceRows": self.inference_rows, "inferenceSource": "Iceberg default; property unset", "icebergVectorizationEnabled": False,
                         "compactionConcurrentGroups": 5,
                         "sparkSettings": {k:v for k,v in self.spark.sparkContext.getConf().getAll() if k in {
                             "spark.executor.cores","spark.executor.instances","spark.executor.memory","spark.executor.memoryOverhead",
                             "spark.driver.cores","spark.driver.memory","spark.driver.memoryOverhead","spark.memory.offHeap.enabled","spark.memory.offHeap.size",
                             "spark.plugins","spark.shuffle.manager","spark.sql.iceberg.vectorization.enabled","spark.sql.adaptive.enabled",
                             "spark.io.compression.codec","spark.sql.parquet.compression.codec","spark.comet.enabled","spark.comet.scan.icebergNative.enabled",
                             "spark.comet.explain.fallback.enabled","spark.comet.shuffle.compression.codec","spark.comet.exec.spill.compression.codec"}}}
        self.manifest["applicationJarSha256"] = hashlib.sha256(pathlib.Path("/opt/spark/bench/spark-bench-jobs.jar").read_bytes()).hexdigest()
        self.manifest["queryRunnerSha256"] = hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest()
        self.save("manifest.json", self.manifest)
        self.c.store(self.jvm.java.io.File(str(self.root / "effective.properties")).toPath())

    def save(self, name, data):
        (self.root / name).write_text(json.dumps(data, indent=2, default=str))

    def record(self, obj):
        with self.records.open("a") as out:
            out.write(json.dumps(obj, default=str) + "\n")
        print("SELECT_BENCH " + json.dumps(obj, default=str), flush=True)

    def sql(self, statement):
        return self.spark.sql(statement)

    def measured(self, label, fn, **extra):
        self.spark.sparkContext.setJobGroup(label, label)
        metrics = self.jvm.dev.sparkbench.benchmarks.QueryMetrics(self.spark._jsparkSession)
        started_at = datetime.now(timezone.utc).isoformat()
        start = time.perf_counter()
        status = "success"
        try:
            result = fn()
            elapsed = time.perf_counter() - start
            return result
        except Exception:
            status = "failed"
            raise
        finally:
            elapsed = time.perf_counter() - start if status == "failed" else elapsed
            counters = json.loads(metrics.finish())
            self.record(dict(label=label, startedAt=started_at, wallSeconds=elapsed, status=status, taskMetrics=counters, **extra))
            self.spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
            self.spark.sparkContext.setLocalProperty("spark.job.description", None)

    def stats(self, table):
        return self.sql(f"SELECT count(*) AS files,sum(file_size_in_bytes) AS bytes,sum(record_count) AS rows FROM {table}.files").first().asDict()

    def snapshot(self, table):
        return int(self.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0])

    def fingerprint(self, table, variant=False):
        cols = []
        for field in self.spark.table(table).schema.fields:
            col = ident(field.name)
            if field.name == "attributes":
                col = "ocsf_variant_digest(to_json(attributes))" if variant else "ocsf_typed_map_digest(eventtype,attributes)"
            cols.append(col)
        expr = ','.join(cols)
        result = self.sql(f"SELECT count(*),sum(cast(xxhash64({expr}) AS DECIMAL(38,0))),sum(cast(xxhash64(9173,{expr}) AS DECIMAL(38,0))) FROM {table}").first()
        return [int(result[0]), str(result[1]), str(result[2])]

    def prepare(self):
        self.measured("generate-map", lambda: self.jvm.dev.sparkbench.dataset.Generator.prepare(self.spark._jsparkSession, self.c))
        baseline = self.sql(f"SELECT snapshot_id FROM {self.map}.refs WHERE name='benchmark_input'").first()[0]
        source = self.spark.table(self.map).schema
        if self.spark.catalog.tableExists(self.variant):
            prop = dict((r[0],r[1]) for r in self.sql(f"SHOW TBLPROPERTIES {self.variant}").collect())
            if prop.get("benchmark.variant.encoding") != "ocsf-native-v1":
                raise RuntimeError("Existing Variant table has a different type-conversion contract")
            if prop.get("write.parquet.variant-inference-buffer-size", str(self.inference_rows)) != str(self.inference_rows):
                raise RuntimeError("Existing Variant table has a different inference buffer")
            if prop.get("benchmark.source.snapshot") != str(baseline):
                raise RuntimeError("Existing Variant table has different source input; choose a fresh table")
            if self.sql(f"SELECT 1 FROM {self.variant}.refs WHERE name='variant_input'").count() != 1:
                raise RuntimeError("Incomplete Variant conversion; preserve it and choose a fresh table")
        else:
            ddl = ','.join(f"{ident(f.name)} {'VARIANT' if f.name == 'attributes' else f.dataType.simpleString()}{'' if f.nullable else ' NOT NULL'}" for f in source.fields)
            buckets = self.c.integer("dataset.buckets")
            self.sql(f"CREATE TABLE {self.variant} ({ddl}) USING iceberg PARTITIONED BY (hours(eventtime),bucket({buckets},cid),bucket({buckets},eventtype)) TBLPROPERTIES ('format-version'='3','write.parquet.compression-codec'='zstd','write.parquet.shred-variants'='true','benchmark.variant.encoding'='ocsf-native-v1','write.target-file-size-bytes'='10485760','write.distribution-mode'='none','write.metadata.metrics.default'='full','gc.enabled'='false','benchmark.source.snapshot'='{baseline}')")
            from pyspark.sql import Observation, functions as F
            observation = Observation("source_values")
            data = self.sql(f"SELECT *,_partition AS __partition FROM {self.map} VERSION AS OF {baseline}")
            data = data.withColumn("__typed", F.expr("ocsf_typed_record(eventtype,attributes)"))
            selected = [F.col("__typed.value").alias("attributes") if f.name == "attributes" else F.col(ident(f.name)) for f in source.fields]
            data = data.select(*selected, F.col("__typed.digest").alias("__digest"), F.col("__partition"))
            hash_columns = [F.col("__digest") if f.name == "attributes" else F.col(ident(f.name)) for f in source.fields]
            data = data.observe(observation, F.count(F.lit(1)).alias("rows"),
                                F.sum(F.xxhash64(*hash_columns).cast("decimal(38,0)")).alias("hash1"),
                                F.sum(F.xxhash64(F.lit(9173), *hash_columns).cast("decimal(38,0)")).alias("hash2"))
            def write():
                (data.repartition(self.c.integer("spark.shufflePartitions"), F.col("__partition"))
                     .sortWithinPartitions("__partition").select(*[ident(f.name) for f in source.fields])
                     .writeTo(self.variant).append())
            self.measured("convert-variant", write, sourceChecksumsIncluded=True)
            observed = observation.get
            source_fingerprint = [int(observed['rows']), str(observed['hash1']), str(observed['hash2'])]
            self.sql(f"ALTER TABLE {self.variant} SET TBLPROPERTIES ('benchmark.source.typed-fingerprint'={literal(json.dumps(source_fingerprint))})")
            self.sql(f"ALTER TABLE {self.variant} CREATE TAG variant_input AS OF VERSION {self.snapshot(self.variant)}")
        self.save("schemas.json", {"map": json.loads(self.spark.table(self.map).schema.json()),
                                    "variant": json.loads(self.spark.table(self.variant).schema.json())})
        props = dict((r[0],r[1]) for r in self.sql(f"SHOW TBLPROPERTIES {self.variant}").collect())
        if 'benchmark.source.typed-fingerprint' in props:
            expected = json.loads(props['benchmark.source.typed-fingerprint'])
        else:
            # Supports the small typed probe created before fused source observations.
            expected = self.fingerprint(self.map)
        if self.stats(self.variant)['rows'] != expected[0]:
            raise RuntimeError("Conversion record count differs from the source observation")
        self.save("input-validation.json", {"expectedTypedFingerprint": expected,
                                            "sourceObservation": 'benchmark.source.typed-fingerprint' in props,
                                            "valueValidation": "full target check after compaction",
                                            "mapBaselineSnapshot": baseline, "map": self.stats(self.map),
                                            "sourceMap": self.sql(f"SELECT count(*) AS files,sum(file_size_in_bytes) AS bytes,sum(record_count) AS rows FROM {self.map}.files VERSION AS OF {baseline}").first().asDict(),
                                            "variant": self.stats(self.variant)})
        for kind, table in [("map", self.map), ("variant", self.variant)]:
            # Retain already-sorted output on reruns; never restore it before SELECT measurements.
            if self.sql(f"SELECT 1 FROM {table}.refs WHERE name='select_sorted'").count():
                continue
            before = self.stats(table)
            self.sql(f"ALTER TABLE {table} WRITE ORDERED BY eventtype ASC NULLS FIRST,cid ASC NULLS FIRST,sid ASC NULLS FIRST")
            self.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.target-file-size-bytes'='536870912')")
            statement = f"CALL bench.system.rewrite_data_files(table=>'{table}',strategy=>'sort',sort_order=>'eventtype ASC NULLS FIRST,cid ASC NULLS FIRST,sid ASC NULLS FIRST',options=>map('rewrite-all','true','target-file-size-bytes','536870912','max-concurrent-file-group-rewrites','5'))"
            (self.root / ("sort-" + kind + ".sql")).write_text(statement + ";\n")
            result = self.measured("sort-" + kind, lambda: [r.asDict() for r in self.sql(statement).collect()])
            for row in result:
                if any('failed' in k and isinstance(v, (int,float)) and v > 0 for k,v in row.items()):
                    raise RuntimeError("Compaction reported failed groups")
            observed = self.fingerprint(table, kind == "variant")
            if observed != expected:
                raise RuntimeError("Compaction changed data fingerprint: " + kind)
            self.sql(f"ALTER TABLE {table} CREATE TAG select_sorted AS OF VERSION {self.snapshot(table)}")
            self.save("sort-" + kind + ".json", dict(before=before, after=self.stats(table), procedure=result, fingerprint=observed,
                                                     sortOrderIds=[r[0] for r in self.sql(f"SELECT DISTINCT sort_order_id FROM {table}.files").collect()]))
        self.save("sorted-validation.json", {"fingerprint": expected, "map": self.stats(self.map), "variant": self.stats(self.variant)})

    def footers(self, table=None, kind="variant"):
        """Inspect current files, not stale baseline files or merely the writer flag."""
        report = []
        table = table or self.variant
        for row in self.sql(f"SELECT file_path,record_count,file_size_in_bytes FROM {table}.files").collect():
            detail = json.loads(self.jvm.dev.sparkbench.jobs.ParquetFooters.inspect(self.spark._jsparkSession, row[0], kind))
            detail['compressedBytes']['footerAndOther'] = int(row[2]) - sum(detail['compressedBytes'].values())
            report.append(dict(file=row[0], rows=row[1], bytes=row[2], **detail))
        self.save(kind + "-footers.json", report)
        return report

    def find_keys(self, footers):
        by_path = {r["file"]: set(r["typedKeys"]) for r in footers}
        types = self.sql(f"SELECT eventtype,count(*) AS n FROM {self.map} GROUP BY eventtype ORDER BY n DESC").collect()
        for event in types:
            scope = f"eventtype={literal(event[0])}"
            files = [r[0] for r in self.sql(f"SELECT DISTINCT _file FROM {self.variant} WHERE {scope}").collect()]
            sets = [by_path[p] for p in files]
            common, union = set.intersection(*sets), set.union(*sets)
            counts = self.sql(f"SELECT key,count(*) AS n FROM {self.map} LATERAL VIEW explode(map_keys(attributes)) t AS key WHERE {scope} GROUP BY key ORDER BY n DESC,key").collect()
            scalar_types = json.loads(self.jvm.dev.sparkbench.jobs.OcsfVariant.scalarTypesJson(event[0]))
            shredded = next((r[0] for r in counts if r[0] in common and r[0] in scalar_types), None)
            residual = next((r[0] for r in counts if r[0] not in union and r[0] in scalar_types), None)
            if shredded and residual:
                result = {}
                for label, key in [("shredded", shredded), ("residual", residual)]:
                    sql_type = scalar_types[key]
                    expression = attr_expr(key, False, sql_type)
                    value = self.sql(f"SELECT {expression} AS value,count(*) n FROM {self.map} WHERE {scope} AND {expression} IS NOT NULL GROUP BY {expression} ORDER BY n DESC,value LIMIT 1").first()
                    result[label] = dict(key=key, sqlType=sql_type, value=value[0], expectedMatches=value[1], scope=scope,
                                         relevantFiles=files, filesWithTypedKey=sum(key in s for s in sets),
                                         totalRelevantFiles=len(sets))
                self.save("key-selection.json", result)
                return result
        raise RuntimeError("No strictly shredded/residual key pair found. Do not mislabel mixed file layouts; inspect footers or use a dedicated inference fixture.")

    def parameters(self, keys, variant):
        heavy = self.sql(f"SELECT cid,sid,count(*) n FROM {self.map} GROUP BY cid,sid ORDER BY n DESC,cid,sid LIMIT 1").first()
        schema = self.spark.table(self.map).schema
        columns = set(schema.fieldNames())
        def field(path):
            col = path.replace('.', '__')
            return ident(col) if col in columns else attr_expr(path, variant)
        start = self.c.get("dataset.hour").replace('T',' ').replace('Z','')
        import datetime
        end = (datetime.datetime.fromisoformat(start) + datetime.timedelta(minutes=10)).isoformat(' ')
        rules = [r['pattern'] for r in json.loads(pathlib.Path("/opt/spark/bench/sql/regex-rules.json").read_text())]
        command = "coalesce(" + field("process.cmd_line") + "," + field("actor.process.cmd_line") + ")"
        params = dict(table=self.variant if variant else self.map, customer=literal(heavy[0]), machine=literal(heavy[1]),
                      start=literal(start), end=literal(end), process_name=field("process.file.name"),
                      process_pid=field("process.pid"), actor_pid=field("actor.process.pid"), dns_name=field("query.hostname"),
                      dst_ip=field("dst_endpoint.ip"), dst_port=field("dst_endpoint.port"), command=command,
                      regex_one=literal(rules[0]),
                      regex_counts=','.join(f"sum(CASE WHEN {command} RLIKE {literal(r)} THEN 1 ELSE 0 END) AS rule_{i}" for i,r in enumerate(rules)),
                      wide_fields=','.join(("ocsf_variant_digest(to_json(attributes)) AS attributes" if variant else "ocsf_typed_map_digest(eventtype,attributes) AS attributes") if c == 'attributes' else ident(c) for c in schema.fieldNames()))
        for label in ["shredded", "residual"]:
            params[label + "_scope"] = keys[label]["scope"]
            params[label + "_expr"] = attr_expr(keys[label]["key"], variant, keys[label]["sqlType"])
            value = keys[label]["value"]
            params[label + "_value"] = literal(value) if isinstance(value,str) else str(value).lower()
        return params

    def consume(self, df):
        """Execute every output expression; distributed, bounded output and order-independent checksums."""
        # The JVM RDD boundary retains sorts and consumes every projected value.
        # Hashing/row conversion are part of the timed sink and identical for both tables.
        return json.loads(self.jvm.dev.sparkbench.benchmarks.QueryMetrics.consume(df._jdf))

    def queries(self):
        initial_snapshots = {table: self.snapshot(table) for table in [self.map, self.variant]}
        for table in [self.map, self.variant]:
            if not self.sql(f"SELECT 1 FROM {table}.refs WHERE name='select_sorted'").count():
                raise RuntimeError("Prepare and sort both tables before queries")
            tagged = self.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='select_sorted'").first()[0]
            if initial_snapshots[table] != tagged:
                raise RuntimeError("Current input differs from retained sorted snapshot")
        rules = json.loads(pathlib.Path("/opt/spark/bench/sql/regex-rules.json").read_text())
        for rule in rules:
            observed = self.sql(f"SELECT {literal(rule['positive'])} RLIKE {literal(rule['pattern'])}, {literal(rule['negative'])} RLIKE {literal(rule['pattern'])}").first()
            if tuple(observed) != (True, False):
                raise RuntimeError("Regex fixture failed: " + rule['id'])
        self.save("regex-rules.json", rules)
        self.save("table-state.json", {kind: dict(stats=self.stats(table), schema=json.loads(self.spark.table(table).schema.json()),
                                                 snapshot=self.snapshot(table), sortOrderIds=[r[0] for r in self.sql(f"SELECT DISTINCT sort_order_id FROM {table}.files").collect()])
                                      for kind, table in [('map',self.map),('variant',self.variant)]})
        self.save("variant-type-examples.json", [r.asDict() for r in self.sql(f"SELECT eventtype,schema_of_variant(attributes) AS schema FROM {self.variant} LIMIT 5").collect()])
        reference = pathlib.Path(self.args.reference_run) if self.args.reference_run else None
        if reference:
            old = json.loads((reference / "table-state.json").read_text())
            for kind, table in [('map',self.map),('variant',self.variant)]:
                if old[kind]['snapshot'] != initial_snapshots[table]:
                    raise RuntimeError("Reference SQL belongs to different input snapshots")
            if json.loads((reference / "status.json").read_text()).get('status') != 'success':
                raise RuntimeError("Reference run is incomplete")
            reference_fingerprints = {(r['query'],r['table']):r['fingerprint'] for r in json.loads((reference / "query-validation.json").read_text())}
            keys = json.loads((reference / "key-selection.json").read_text())
            for name in ['key-selection.json','map-footers.json','variant-footers.json']:
                (self.root / name).write_bytes((reference / name).read_bytes())
        else:
            self.footers(self.map, "map")
            keys = self.find_keys(self.footers())
        templates = json.loads(pathlib.Path("/opt/spark/bench/sql/queries.json").read_text())
        summary = []
        params = {} if reference else {False: self.parameters(keys, False), True: self.parameters(keys, True)}
        for query in templates:
            fingerprints = {}
            for kind, variant in [("map", False), ("variant", True)]:
                text = (reference / f"{query['id']}-{kind}.sql").read_text().rstrip().rstrip(';') if reference else query["sql"].format(**params[variant])
                (self.root / f"{query['id']}-{kind}.sql").write_text(text + ";\n")
                for rep in range(3):
                    result = {}
                    def action():
                        df = self.sql(text)
                        result["fingerprint"] = self.consume(df)
                        result["df"] = df
                    label = f"{query['id']}-{kind}-{'warmup' if rep == 0 else rep}"
                    self.measured(label, action, query=query['id'], table=kind, warmup=rep == 0, repetition=rep)
                    plan = result["df"]._jdf.queryExecution().executedPlan().toString()
                    (self.root / f"{label}.plan.txt").write_text(plan)
                    self.save(label + "-coverage.json", dict(engine=self.args.engine, nativePlanMarkers=sorted(set(re.findall(r"Comet[A-Za-z0-9_]+",plan))),
                                                              note="Markers in saved executed plan; AQE plans can include initial and final sections."))
                    if query['id'] in ['Q09', 'Q10']:
                        key = keys['shredded' if query['id'] == 'Q09' else 'residual']
                        expected = "[" + str(key['expectedMatches']) + "]"
                        if result['fingerprint']['samples'] != [expected]:
                            raise RuntimeError("Key search disagrees with independently selected match count: " + label)
                    previous = fingerprints.get(kind)
                    if previous is not None and previous != result["fingerprint"]["fingerprint"]:
                        raise RuntimeError("Non-deterministic query output " + label)
                    fingerprints[kind] = result["fingerprint"]["fingerprint"]
                    self.save(label + "-output.json", result["fingerprint"])
                if reference and fingerprints[kind] != reference_fingerprints[(query['id'],kind)]:
                    raise RuntimeError("Engine query output differs from reference: " + query['id'] + "/" + kind)
                summary.append(dict(query=query['id'], table=kind, fingerprint=fingerprints[kind]))
            if fingerprints['map'] != fingerprints['variant']:
                raise RuntimeError("Map/Variant query results differ: " + query['id'])
        if any(self.snapshot(table) != snapshot for table,snapshot in initial_snapshots.items()):
            raise RuntimeError("Input snapshot changed during SELECT measurements")
        self.save("query-validation.json", summary)
        records = [json.loads(line) for line in self.records.read_text().splitlines()]
        timings = []
        for query in templates:
            row = dict(query=query['id'], name=query['name'])
            for kind in ['map','variant']:
                values = [r['wallSeconds'] for r in records if r.get('query') == query['id'] and r.get('table') == kind and not r.get('warmup')]
                row[kind] = dict(seconds=values, medianSeconds=statistics.median(values))
            timings.append(row)
        self.save("summary.json", timings)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', required=True)
    p.add_argument('--phase', choices=['all','prepare','queries','probe'], default='all')
    p.add_argument('--target-bytes', type=int)
    p.add_argument('--reference-run')
    p.add_argument('--engine', choices=['oss','comet'], default='oss')
    args = p.parse_args()
    e = Experiment(args)
    try:
        if args.phase in ['all','prepare','probe']: e.prepare()
        if args.phase in ['all','queries','probe']: e.queries()
        e.save('status.json', {'status':'success'})
    except Exception as exc:
        e.save('status.json', {'status':'failed','error':str(exc)})
        raise
    finally:
        e.spark.stop()


if __name__ == '__main__':
    main()
