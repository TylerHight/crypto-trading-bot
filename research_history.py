"""Bounded, read-only access to persisted research and alert history."""
import json
import math
import sqlite3
from contextlib import closing

import cache


def _filters(start, end, limit, offset, maximum):
    if type(limit) is not int or not 1 <= limit <= maximum or type(offset) is not int or not 0 <= offset <= 100000:
        raise ValueError('Invalid history page.')
    for value in (start, end):
        if value is not None and (type(value) not in (int, float) or not math.isfinite(value)):
            raise ValueError('Invalid time bound.')
    if start is not None and end is not None and start >= end:
        raise ValueError('Start must precede end.')
    clauses, args = [], []
    if start is not None:
        clauses.append('recorded_at >= ?'); args.append(start)
    if end is not None:
        clauses.append('recorded_at < ?'); args.append(end)
    return clauses, args


def watchlists(start=None, end=None, limit=5, offset=0):
    clauses, args = _filters(start, end, limit, offset, 10)
    where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
    with closing(cache.connect()) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute('SELECT * FROM watchlist_history' + where + ' ORDER BY recorded_at DESC, id DESC LIMIT ? OFFSET ?', (*args, limit + 1, offset)).fetchall()
        snapshots = []
        for row in rows[:limit]:
            snapshot = dict(row)
            snapshot['items'] = [dict(item) for item in db.execute('SELECT rank, symbol, name, thesis, risk, sources, kraken_pairs FROM watchlist_history_items WHERE snapshot_id = ? ORDER BY rank', (row['id'],))]
            for item in snapshot['items']:
                item['sources'] = json.loads(item['sources'])
                item['kraken_pairs'] = json.loads(item['kraken_pairs'])
            snapshots.append(snapshot)
    return {'snapshots': snapshots, 'next_offset': offset + limit if len(rows) > limit else None,
            'note': 'Times are Unix seconds UTC. Baseline records capture only the last state available at migration; earlier lists are not recoverable.'}


def alert_changes(alert_id=None, product=None, start=None, end=None, limit=20, offset=0, product_contains=None, action=None):
    clauses, args = _filters(start, end, limit, offset, 50)
    if alert_id is not None:
        if type(alert_id) is not int or alert_id < 1:
            raise ValueError('Invalid alert ID.')
        clauses.append('alert_id = ?'); args.append(alert_id)
    if product is not None:
        if not isinstance(product, str) or not 1 <= len(product) <= 50:
            raise ValueError('Invalid product.')
        clauses.append('product = ?'); args.append(product.strip().upper())
    if product_contains is not None:
        if not isinstance(product_contains, str) or not 1 <= len(product_contains.strip()) <= 50:
            raise ValueError('Invalid product filter.')
        clauses.append('instr(product, ?) > 0'); args.append(product_contains.strip().upper())
    if action is not None:
        if action not in ('created', 'edited', 'cancelled', 'triggered', 'baseline', 'hidden'):
            raise ValueError('Invalid history event.')
        clauses.append('action = ?'); args.append(action)
    where = ' WHERE ' + ' AND '.join(clauses) if clauses else ''
    with closing(cache.connect()) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute('''SELECT alert_history.*, (SELECT e.triggered_at FROM alert_events e
            WHERE e.alert_id=alert_history.alert_id ORDER BY e.id DESC LIMIT 1) AS triggered_at
            FROM alert_history''' + where + ' ORDER BY recorded_at DESC, id DESC LIMIT ? OFFSET ?', (*args, limit + 1, offset)).fetchall()
    return {'changes': [dict(row) for row in rows[:limit]], 'next_offset': offset + limit if len(rows) > limit else None,
            'note': 'Times are Unix seconds UTC. Baselines are current states captured during migration, not creation or edit events.'}
