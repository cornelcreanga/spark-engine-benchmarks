"""Stable selections from the analytics registry and opt-in diagnostic variants."""
from analytics_pages import PAGE_IDS


def ids(*numbers):
    return tuple(f'Q{i:02}' for i in numbers)


SUITES = {
    'smoke': ids(1, 8, 10, 16, 19, 23, 25, 36, 39, 49),
    'core': ids(1, 2, 8, 9, 10, 12, 13, 15, 16, 17, 18, 20, 21, 23, 24, 25, 26, 29,
                32, 34, 36, 38, 39, 42, 54),
    'page-index': PAGE_IDS,
    'selective-decoding': ids(8, 9, 10, 15, 17, 19, 51, 52),
    'nested': ids(*range(35, 45)),
    'storage': ids(16, 17, 18),
    'windows': ids(5, 21, 28, 56, 58, 59),
    'planning': ids(55, 62, 63),
    'distributed': ids(5, 20, 21, *range(23, 35), 46, 47, 48, 56, 58, 59, 60, 61, 62, 63),
    'full': ids(*range(1, 64)),
    'extended': ids(*range(64, 83)),
    'ds-patterns': ids(*range(83, 88)),
    'skew-join': ids(88),
}
EXTRA = SUITES['extended'] + SUITES['ds-patterns'] + SUITES['skew-join']
ALL_IDS = SUITES['full'] + EXTRA
DIAGNOSTICS = ('selective-decoding', 'nested', 'storage')


def selection(suites, query_ids):
    if suites and query_ids:
        raise ValueError('Choose --suite or --query-ids')
    names = suites or ([] if query_ids else ['full'])
    if len(set(names)) != len(names) or set(names) - SUITES.keys():
        raise ValueError('Unknown or duplicate suite')
    requested = query_ids.split(',') if query_ids else list({q for name in names for q in SUITES[name]})
    if len(set(requested)) != len(requested) or set(requested) - set(ALL_IDS):
        raise ValueError('Unknown or duplicate query ID')
    return dict(suites=names, ids=[q for q in ALL_IDS if q in requested],
                diagnostics=[name for name in DIAGNOSTICS if name in names])
