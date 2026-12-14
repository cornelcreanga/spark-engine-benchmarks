"""Controlled local Parquet storage probes derived from a pinned Iceberg snapshot."""
from analytics_reference import fingerprint


def inspect_copy(app, path, mode, probes):
    files = list(path.glob('*.parquet'))
    if len(files) != 1:
        raise RuntimeError('Expected one Parquet file per storage control')
    jvm = app.jvm
    parquet = jvm.org.apache.parquet.hadoop
    source = parquet.util.HadoopInputFile.fromPath(jvm.org.apache.hadoop.fs.Path(files[0].as_uri()),
                                                 app.spark._jsc.hadoopConfiguration())
    reader = parquet.ParquetFileReader.open(source)
    try:
        if len(reader.getRowGroups()) != 1:
            raise RuntimeError('Expected one row group for the bounded storage controls')
        group = reader.getRowGroups()[0]
        columns = {}
        for col in group.getColumns():
            name = col.getPath().toDotString()
            stats = col.getEncodingStats()
            bloom = reader.readBloomFilter(col)
            if stats is None or str(col.getCodec()) != 'ZSTD':
                raise RuntimeError('Missing Parquet encoding statistics or wrong compression')
            dictionary = stats.hasDictionaryEncodedPages()
            if (dictionary != (mode == 'dictionary' and name == 'eventtype') or
                    (dictionary and stats.hasNonDictionaryEncodedPages())):
                raise RuntimeError('Unexpected dictionary encoding for '+name)
            if (bloom is not None) != (mode == 'bloom' and name == 'eventid'):
                raise RuntimeError('Unexpected Bloom filter presence')
            if name not in probes:
                continue
            bounds = col.getStatistics()
            lo, hi = bounds.genericGetMin().toStringUsingUTF8(), bounds.genericGetMax().toStringUsingUTF8()
            if not all(lo <= v <= hi for v in probes[name]):
                raise RuntimeError('Storage probe outside row group statistics')
            membership = None
            if bloom is not None:
                binary = jvm.org.apache.parquet.io.api.Binary
                membership = [bloom.findHash(bloom.hash(binary.fromString(v))) for v in probes[name]]
                if membership != [True,False]:
                    raise RuntimeError('Bloom filter cannot distinguish the calibrated probes')
            columns[name] = dict(dictionary=dictionary, bloomBytes=bloom.getBitsetSize() if bloom is not None else 0,
                                 bloomMayContain=membership, min=lo, max=hi, compressedBytes=col.getTotalSize())
        if set(columns) != set(probes):
            raise RuntimeError('Missing storage control column')
        return dict(columns=columns, rows=group.getRowCount(), fileBytes=files[0].stat().st_size)
    finally:
        reader.close()


def storage_cases(app, params, ref):
    source = params['map']
    if source != app.views['map']:
        raise ValueError('Storage controls must use the pinned MAP source')
    table, snapshot = source.split(' VERSION AS OF ')
    ref.expected[16,'metadata'] = [(len(ref.events),)]
    yield 'Q16', 'map', 'metadata', (
        f'SELECT sum(record_count) FROM {table}.files VERSION AS OF {snapshot} WHERE content=0'
    ), dict(matches=len(ref.events))
    data = app.sql(f'SELECT eventid,eventtype,severity_id FROM {source}').coalesce(1)
    # Use a deterministic order with neither lookup column as the leading key.
    data = data.sortWithinPartitions('severity_id','eventid')
    rows = [(e.eventid,e.eventtype,e.severity_id) for e in ref.events]
    expected = fingerprint(rows)
    probes = dict(eventid=[sorted(r[0] for r in rows)[len(rows)//2],app.zero_match['eventid']],
                  eventtype=['file_activity','file_activity_missing'])
    copies = {}
    for mode in ('plain','bloom','dictionary'):
        path = app.root/'storage'/mode
        opts = {'compression':'zstd', 'parquet.enable.dictionary':'false',
                'parquet.enable.dictionary#eventtype':str(mode == 'dictionary').lower(),
                'parquet.bloom.filter.enabled#eventid':str(mode == 'bloom').lower(),
                'parquet.bloom.filter.expected.ndv#eventid':str(len(rows))}
        data.write.options(**opts).mode('errorifexists').parquet(path.as_uri())
        inventory = inspect_copy(app, path, mode, probes)
        table = f'parquet.`{path.as_uri()}`'
        actual = app.consume(app.sql('SELECT eventid,eventtype,severity_id FROM '+table))['fingerprint']
        if list(map(str,actual)) != expected:
            raise RuntimeError('Storage copy differs from pinned input')
        copies[mode] = dict(table=table, options=opts, fingerprint=expected, **inventory)
    app.save('storage-controls.json',dict(source=source, probes=probes, copies=copies,
             note='Standalone local Parquet copies. Filter membership and encoding do not prove reader use.'))
    for i, (column, values) in enumerate(probes.items()):
        for value, kind in zip(values, ('hit','miss')):
            matches = [r for r in rows if r[i] == value]
            if bool(matches) != (kind == 'hit'):
                raise RuntimeError('Storage control cardinality changed')
            case = column+'-'+kind
            ref.expected[17,case] = matches
            for mode in ('plain','bloom' if column == 'eventid' else 'dictionary'):
                table = copies[mode]['table']
                sql = f'SELECT eventid,eventtype,severity_id FROM {table} WHERE {column}={app.shared.literal(value)}'
                yield 'Q17', mode, case, sql, dict(matches=len(matches), column=column)
