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


def validate_reference_suite(reference, templates, kinds, selected_ids=None):
    """Reject references from a different suite before running timed queries."""
    ids = {q['id'] for q in templates}
    if selected_ids is not None and (not selected_ids or set(selected_ids) - ids or len(set(selected_ids)) != len(selected_ids)):
        raise ValueError('Unknown or duplicate query ID')
    selected = [q for q in templates if selected_ids is None or q['id'] in selected_ids]
    required = {(q['id'], kind) for q in selected for kind in kinds}
    rows = json.loads((reference / 'query-validation.json').read_text())
    actual = [(r['query'], r['table']) for r in rows]
    if len(actual) != len(set(actual)) or not required.issubset(actual) or (selected_ids is None and set(actual) != required):
        raise RuntimeError('Reference belongs to a different query suite; create a new OSS reference run')
    if any(not (reference / f'{query}-{kind}.sql').is_file() for query,kind in required):
        raise RuntimeError('Reference is missing SQL for the current query suite')
    if not (reference / 'query-suite.json').is_file() or json.loads((reference / 'query-suite.json').read_text()) != templates:
        raise RuntimeError('Reference belongs to a different query suite definition')
    features = {q['feature'] for q in selected}
    if 'selective-powershell-regex' in features and not (reference / 'powershell-hunt-selection.json').is_file():
        raise RuntimeError('Reference is missing the PowerShell hunt selection')
    if features.intersection({'selective-filter-count','late-payload-materialization'}) and not (reference / 'late-filter-selection.json').is_file():
        raise RuntimeError('Reference is missing the shared late-filter selection')
    if 'zero-match-late-payload-materialization' in features and not (reference / 'zero-match-selection.json').is_file():
        raise RuntimeError('Reference is missing the zero-match selection')


def render_query_sql(query, params):
    description = ' '.join(query['description'].split())
    feature = ' '.join(query['featureDescription'].split())
    return f"-- {query['id']}: {description}\n-- Feature: {feature}\n" + query['sql'].format(**params)


def check_attribute_counts(samples, primary, secondary):
    expected = [primary['expectedMatches'], secondary['expectedMatches']]
    if len(samples) != 1 or json.loads(samples[0]) != expected:
        raise RuntimeError('Attribute lookup disagrees with independently selected match counts')


def check_late_filter_output(feature, output, selection):
    if feature == 'zero-match-late-payload-materialization':
        if list(map(str, output['fingerprint'])) != ['0','0','0'] or output.get('samples'):
            raise RuntimeError('Zero-match payload query returned rows or a nonempty fingerprint')
        return
    expected = int(selection['expectedMatches'])
    if feature == 'selective-filter-count' and (len(output['samples']) != 1 or json.loads(output['samples'][0]) != [expected]):
        raise RuntimeError('Filtered COUNT disagrees with independently selected match count')
    if feature == 'late-payload-materialization' and int(output['fingerprint'][0]) != expected:
        raise RuntimeError('Materialized payload row count differs from filtered COUNT')


ZERO_MATCH_PROBES = (
    '80000000-0000-4000-8000-000000000000',
    '40000000-0000-4000-8000-000000000000',
    'c0000000-0000-4000-8000-000000000000',
)


def select_zero_match_probe(counts, bounds):
    """Reject existing and trivially file-prunable probes; never assume absence."""
    for candidate, matches in counts:
        if int(matches) != 0:
            continue
        possible = sum(lower is None or upper is None or lower <= candidate <= upper for lower,upper in bounds)
        if not possible:
            continue
        return dict(eventid=candidate, predicate='eventid='+literal(candidate), expectedMatches=0,
                    candidateDataFiles=possible, dataFiles=len(bounds),
                    filesWithUnknownBounds=sum(lower is None or upper is None for lower,upper in bounds),
                    selectionMethod='Untimed scalar COUNT verifies absence; at least one file survives conservative event-ID bounds.',
                    note='File-bound overlap does not guarantee row-group/page reads; Bloom filters, dictionaries and other pruning may still reject all rows.')
    raise RuntimeError('No verified-absent event ID survives file bounds; zero-match calibration failed')


def powershell_scope(process_name):
    return ("eventtype='process_activity' AND activity_id=1 AND " + process_name
            + " IN ('powershell.exe','powershell','pwsh.exe','pwsh')")


def check_powershell_hunt(feature, output, selection):
    if feature != 'selective-powershell-regex':
        return
    matches = int(output['fingerprint'][0])
    eligible = int(selection['eligibleRows'])
    limit = eligible * selection['maxMatchFraction']
    if 'expectedMatches' in selection:
        if matches != selection['expectedMatches']:
            raise RuntimeError('Unexpected number of generated Q11 matches')
        # A small analytics fixture still contains its first positive example.
        limit = max(1, limit)
    if matches > eligible or matches > limit:
        raise RuntimeError('PowerShell hunt is not rare for this input; inspect the rule and dataset')
    selection['matches'] = matches
    selection['actualMatchFraction'] = matches / eligible if eligible else 0
    selection['positiveMatchesPresent'] = matches > 0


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

    def measured(self, label, fn, *, return_record=False, **extra):
        self.spark.sparkContext.setJobGroup(label, label)
        metrics = self.jvm.dev.sparkbench.benchmarks.QueryMetrics(self.spark._jsparkSession)
        started_at = datetime.now(timezone.utc).isoformat()
        start = time.perf_counter()
        status = "success"
        try:
            result = fn()
            elapsed = time.perf_counter() - start
        except Exception:
            status = "failed"
            raise
        finally:
            elapsed = time.perf_counter() - start if status == "failed" else elapsed
            counters = json.loads(metrics.finish())
            record = dict(label=label, startedAt=started_at, wallSeconds=elapsed, status=status, taskMetrics=counters, **extra)
            self.record(record)
            self.spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
            self.spark.sparkContext.setLocalProperty("spark.job.description", None)
        return (result, record) if return_record else result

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
            partition = self.jvm.dev.sparkbench.dataset.Generator.partitioning(self.c)
            self.sql(f"CREATE TABLE {self.variant} ({ddl}) USING iceberg PARTITIONED BY ({partition}) TBLPROPERTIES ('format-version'='3','write.parquet.compression-codec'='zstd','write.parquet.shred-variants'='true','benchmark.variant.encoding'='ocsf-native-v1','write.target-file-size-bytes'='10485760','write.distribution-mode'='none','write.metadata.metrics.default'='full','gc.enabled'='false','benchmark.source.snapshot'='{baseline}')")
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
            order = self.c.eventSortOrder()
            self.sql(f"ALTER TABLE {table} WRITE ORDERED BY {order}")
            self.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.target-file-size-bytes'='536870912')")
            statement = f"CALL bench.system.rewrite_data_files(table=>'{table}',strategy=>'sort',sort_order=>'{order}',options=>map('rewrite-all','true','target-file-size-bytes','536870912','max-concurrent-file-group-rewrites','5'))"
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

    def audit_native_regex(self, frame, label):
        """Inspect expression protobuf field types outside timing; never dump credentials."""
        seen=set(); plans=[frame._jdf.queryExecution().executedPlan()]; evidence=[]; operator_classes=[]; protobuf_fields=set()
        def expression_counts(message):
            native=jvm=0
            entries=message.getAllFields().entrySet().iterator()
            while entries.hasNext():
                entry=entries.next();field=entry.getKey();value=entry.getValue()
                protobuf_fields.add(str(field.getFullName()))
                if field.getName()=='rlike':native+=1
                if field.getName()=='jvm_scalar_udf':jvm+=1
                if str(field.getJavaType())=='MESSAGE':
                    values=value.iterator() if field.isRepeated() else None
                    children=[]
                    if values is not None:
                        while values.hasNext():children.append(values.next())
                    else:children=[value]
                    for child in children:
                        a,b=expression_counts(child);native+=a;jvm+=b
            return native,jvm
        while plans:
            plan=plans.pop();identity=int(self.jvm.java.lang.System.identityHashCode(plan))
            if identity in seen:continue
            seen.add(identity);name=str(plan.getClass().getName())
            operator_classes.append(name)
            if name.endswith('AdaptiveSparkPlanExec'):plans.append(plan.executedPlan())
            if name.endswith('QueryStageExec'):plans.append(plan.plan())
            iterator=plan.children().iterator()
            while iterator.hasNext():plans.append(iterator.next())
            if name.startswith('org.apache.spark.sql.comet.'):
                try:
                    native,jvm=expression_counts(plan.nativeOp())
                    if native or jvm:evidence.append(dict(operator=name,nativeRLikeNodes=native,jvmScalarUdfNodes=jvm))
                except Exception as error:
                    # Some Comet scan wrappers expose no expression protobuf.
                    if 'Project' in name or 'Filter' in name or 'Aggregate' in name:raise RuntimeError('Cannot audit native regex operator '+name) from error
        result=dict(operators=evidence,nativeRLikeNodes=sum(x['nativeRLikeNodes'] for x in evidence),
                    jvmScalarUdfNodes=sum(x['jvmScalarUdfNodes'] for x in evidence),
                    visitedOperatorClasses=sorted(set(operator_classes)),protobufFieldTypes=sorted(protobuf_fields),
                    note='Counts may repeat across nested native operators; presence plus executed scan metrics is the coverage evidence')
        self.save(label+'-native-regex.json',result)
        if not result['nativeRLikeNodes'] or result['jvmScalarUdfNodes']:
            raise RuntimeError('Requested native regex coverage not established: '+label)

    def check_regex_fixtures(self):
        folder = pathlib.Path('/opt/spark/bench/sql')
        rules = json.loads((folder / 'regex-rules.json').read_text())
        self.powershell_hunt = json.loads((folder / 'powershell-hunt.json').read_text())
        for rule in [*rules, self.powershell_hunt]:
            positive = self.sql(f"SELECT {literal(rule['positive'])} RLIKE {literal(rule['pattern'])}").first()[0]
            negatives = [rule['negative'], *rule.get('negatives', [])]
            checks = ','.join(f"{literal(text)} RLIKE {literal(rule['pattern'])}" for text in negatives)
            if positive is not True or any(self.sql('SELECT ' + checks).first()):
                raise RuntimeError('Regex compatibility fixture failed: ' + rule['name'])
        for filename, value in [('regex-rules.json', rules), ('powershell-hunt.json', self.powershell_hunt)]:
            if self.args.reference_run:
                previous = pathlib.Path(self.args.reference_run) / filename
                if not previous.is_file() or json.loads(previous.read_text()) != value:
                    raise RuntimeError('Reference belongs to a different regex catalogue: ' + filename)
            self.save(filename, value)
        return rules

    def powershell_population(self):
        columns = set(self.spark.table(self.map).schema.fieldNames())
        name = ident('process__file__name') if 'process__file__name' in columns else attr_expr('process.file.name')
        eligible = int(self.sql(f'SELECT count(*) FROM {self.map} WHERE ' + powershell_scope(name)).first()[0])
        return dict(eligibleRows=eligible, maxMatchFraction=self.powershell_hunt['maxMatchFraction'],
                    note='Zero matches are allowed for benign input; positive fixtures are checked separately')

    def choose_late_filter(self):
        # Use promoted scalar columns outside the eventtype/cid/sid sort keys.
        fields = {f.name:f.dataType.typeName() for f in self.spark.table(self.map).schema.fields}
        if any(fields.get(name) not in ['long','integer','short','byte'] for name in ['activity_id','severity_id']):
            raise RuntimeError('Late-filter workloads require promoted integral activity_id and severity_id')
        total = int(self.stats(self.map)['rows'])
        target = max(1, round(total * 0.005))
        row = self.sql(f"SELECT activity_id,severity_id,count(*) AS matches FROM {self.map} WHERE activity_id IS NOT NULL AND severity_id IS NOT NULL GROUP BY activity_id,severity_id ORDER BY abs(matches-{target}),activity_id,severity_id LIMIT 1").first()
        if row is None or not 0 < int(row[2]) < total:
            raise RuntimeError('No selective non-null activity/severity predicate found')
        return dict(predicate=f'activity_id={int(row[0])} AND severity_id={int(row[1])}',
                    expectedMatches=int(row[2]), totalRows=total, targetSelectivity=0.005,
                    actualSelectivity=int(row[2])/total,
                    note='Chosen by an untimed narrow-column aggregation; file/page pruning is still possible')

    def choose_zero_match(self):
        fields = {f.name:f.dataType.typeName() for f in self.spark.table(self.map).schema.fields}
        if fields.get('eventid') != 'string':
            raise RuntimeError('Zero-match workload requires the promoted STRING eventid')
        snapshot = self.snapshot(self.map)
        projected = ','.join('count(CASE WHEN eventid='+literal(probe)+' THEN 1 END)' for probe in ZERO_MATCH_PROBES)
        counts = self.sql(f'SELECT {projected} FROM {self.map} VERSION AS OF {snapshot}').first()
        table = self.jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(self.spark._jsparkSession,self.map)
        field_id = int(table.schema().findField('eventid').fieldId())
        files = self.sql(f'SELECT lower_bounds,upper_bounds FROM {self.map}.files VERSION AS OF {snapshot} WHERE content=0').collect()
        def decode(values):
            raw = values.get(field_id) if values else None
            return bytes(raw).decode('utf-8') if raw is not None else None
        bounds = [(decode(row[0]),decode(row[1])) for row in files]
        result = select_zero_match_probe(zip(ZERO_MATCH_PROBES,counts),bounds)
        result.update(snapshot=snapshot,eventidFieldId=field_id)
        if self.snapshot(self.map) != snapshot:
            raise RuntimeError('Input changed during zero-match calibration')
        return result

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
                      regex_counts=','.join(f"sum(CASE WHEN {command} RLIKE {literal(r)} THEN 1 ELSE 0 END) AS rule_{i}" for i,r in enumerate(rules)),
                      powershell_scope=powershell_scope(field("process.file.name")),
                      powershell_hunt_regex=literal(self.powershell_hunt["pattern"]),
                      powershell_command=field("process.cmd_line"),
                      attribute_generator='variant_explode(e.attributes)' if variant else 'explode(e.attributes)',
                      expanded_scope=' OR '.join('('+scope+')' for scope in sorted({keys[label]['scope'] for label in ['shredded','residual']})),
                      expanded_keys=','.join(literal(key) for key in sorted({keys[label]['key'] for label in ['shredded','residual']})),
                      late_predicate=self.late_filter["predicate"],
                      zero_match_predicate=self.zero_match["predicate"],
                      attribute_payload="ocsf_variant_digest(to_json(attributes))" if variant else "ocsf_typed_map_digest(eventtype,attributes)",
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
        rules = self.check_regex_fixtures()
        self.save("table-state.json", {kind: dict(stats=self.stats(table), schema=json.loads(self.spark.table(table).schema.json()),
                                                 snapshot=self.snapshot(table), sortOrderIds=[r[0] for r in self.sql(f"SELECT DISTINCT sort_order_id FROM {table}.files").collect()])
                                      for kind, table in [('map',self.map),('variant',self.variant)]})
        self.save("variant-type-examples.json", [r.asDict() for r in self.sql(f"SELECT eventtype,schema_of_variant(attributes) AS schema FROM {self.variant} LIMIT 5").collect()])
        templates = json.loads(pathlib.Path("/opt/spark/bench/sql/queries.json").read_text())
        self.save("query-suite.json", templates)
        reference = pathlib.Path(self.args.reference_run) if self.args.reference_run else None
        if reference:
            validate_reference_suite(reference, templates, ["map", "variant"])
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
        self.late_filter = json.loads((reference / "late-filter-selection.json").read_text()) if reference else self.choose_late_filter()
        self.save("late-filter-selection.json", self.late_filter)
        self.zero_match = json.loads((reference / "zero-match-selection.json").read_text()) if reference else self.choose_zero_match()
        self.save('zero-match-selection.json', self.zero_match)
        self.powershell_selection = json.loads((reference / "powershell-hunt-selection.json").read_text()) if reference else self.powershell_population()
        self.save("powershell-hunt-selection.json", self.powershell_selection)
        summary = []
        params = {} if reference else {False: self.parameters(keys, False), True: self.parameters(keys, True)}
        for query in templates:
            fingerprints = {}
            for kind, variant in [("map", False), ("variant", True)]:
                text = (reference / f"{query['id']}-{kind}.sql").read_text().rstrip().rstrip(';') if reference else render_query_sql(query, params[variant])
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
                    if query['feature'] == 'attribute-lookup':
                        check_attribute_counts(result['fingerprint']['samples'], keys['shredded'], keys['residual'])
                    check_late_filter_output(query['feature'], result['fingerprint'], self.late_filter)
                    check_powershell_hunt(query['feature'], result['fingerprint'], self.powershell_selection)
                    if query['feature'] == 'selective-powershell-regex':self.save('powershell-hunt-selection.json', self.powershell_selection)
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
            row = {key:query[key] for key in ['id','name','feature','description','featureDescription']}
            row['query'] = row.pop('id')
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
