"""Deterministic SQL expansion for the two structural planning workloads."""
from itertools import product


THRESHOLDS = range(20, 104, 3)
EVENT_TYPES = ('file_activity', 'http_activity', 'network_activity', 'process_activity')
CUSTOMERS = 8


def policy_columns(expanded):
    """Render the same weighted histogram as a score or an explicit truth table."""
    signals = (
        ('machine_signals.is_critical_asset', 'NOT machine_signals.is_critical_asset', 8),
        ('machine_signals.outbound_network_bytes > machine_signals.inbound_network_bytes',
         'machine_signals.outbound_network_bytes <= machine_signals.inbound_network_bytes', 6),
        ('machine_signals.http_error_count > 0', 'machine_signals.http_error_count = 0', 4),
    )
    score = 'machine_signals.inventory_risk_score' + ''.join(
        f' + CASE WHEN {yes} THEN {bonus} ELSE 0 END' for yes, _, bonus in signals)
    columns = []
    for threshold in THRESHOLDS:
        condition = f'{score} >= {threshold}'
        if expanded:
            rules = []
            for flags in product((False, True), repeat=len(signals)):
                limit = threshold
                terms = []
                for flag, (yes, no, bonus) in zip(flags, signals):
                    terms.append(yes if flag else no)
                    if flag:
                        limit -= bonus
                rules.append('(' + ' AND '.join(terms) + f' AND machine_signals.inventory_risk_score >= {limit})')
            condition = '\n    OR '.join(rules)
        columns.append(f'SUM(CASE WHEN {condition} THEN CASE WHEN machine_signals.is_critical_asset THEN 2 ELSE 1 END '
                       f'ELSE 0 END) AS risk_{threshold}')
    return ',\n'.join(columns)


def union_panel(app, source):
    """Spread branches across the volume distribution, keeping every branch nonempty."""
    kinds = ','.join(map(app.shared.literal, EVENT_TYPES))
    rows = app.sql(f"""SELECT cid,count(*) n FROM {source} WHERE eventtype IN ({kinds})
                       GROUP BY cid HAVING count(DISTINCT eventtype)={len(EVENT_TYPES)}
                       ORDER BY n,cid""").collect()
    if len(rows) < CUSTOMERS:
        raise RuntimeError('Q63 needs eight customers with all four event classes')
    return [rows[i*(len(rows)-1)//(CUSTOMERS-1)].cid for i in range(CUSTOMERS)]


def union_sql(template, table, customers, branches, literal):
    """Partition a fixed set of (customer, event class) pairs into disjoint branches."""
    if len(customers) != CUSTOMERS or len(set(customers)) != CUSTOMERS:
        raise ValueError('Q63 needs eight distinct customers')
    if branches == 1:
        groups = [(customers, EVENT_TYPES)]
    elif branches == CUSTOMERS:
        groups = [([cid], EVENT_TYPES) for cid in customers]
    elif branches == CUSTOMERS * len(EVENT_TYPES):
        groups = [([cid], [kind]) for cid,kind in product(customers, EVENT_TYPES)]
    else:
        raise ValueError('Unsupported Q63 branch count')
    return '\nUNION ALL\n'.join(
        template.format(table=table, customers=','.join(map(literal, ids)),
                        event_types=','.join(map(literal, kinds)))
        for ids,kinds in groups)
