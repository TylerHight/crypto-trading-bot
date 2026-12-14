"""Persist the assistant's latest research watchlist."""
import json
import time
from contextlib import closing
from urllib.parse import urlsplit

import cache
import kraken


def get_watchlist():
    with closing(cache.connect()) as db:
        row = db.execute("SELECT value FROM app_settings WHERE key = ?", ('research_watchlist',)).fetchone()
    return json.loads(row[0]) if row else None


def update_watchlist(items, methodology):
    if not isinstance(items, list) or not 1 <= len(items) <= 10 or not isinstance(methodology, str) or not 1 <= len(methodology.strip()) <= 1200:
        raise ValueError('Provide 1–10 candidates and a methodology.')
    cleaned, seen = [], set()
    for item in items:
        if not isinstance(item, dict) or set(item) != {'symbol', 'name', 'thesis', 'risk', 'sources'}:
            raise ValueError('Each candidate needs a symbol, name, thesis, risk, and sources.')
        if any(not isinstance(item[k], str) or not 1 <= len(item[k].strip()) <= limit for k, limit in [('symbol', 24), ('name', 80), ('thesis', 600), ('risk', 600)]):
            raise ValueError('Invalid candidate details.')
        symbol = item['symbol'].strip().upper()
        if symbol in seen:
            raise ValueError('Candidate symbols must be unique.')
        seen.add(symbol)
        urls = item['sources']
        if not isinstance(urls, list) or len(urls) > 5:
            raise ValueError('Provide up to five sources per candidate.')
        for url in urls:
            if not isinstance(url, str) or len(url) > 2048 or urlsplit(url).scheme not in ('http', 'https') or not urlsplit(url).netloc:
                raise ValueError('Sources must be valid HTTP or HTTPS links.')
        cleaned.append({'symbol': symbol, 'name': item['name'].strip(), 'thesis': item['thesis'].strip(),
                        'risk': item['risk'].strip(), 'sources': urls})
    pairs, pairs_time, _ = kraken.catalog()
    for item in cleaned:
        item['kraken_pairs'] = kraken.symbol_matches(item['symbol'], pairs)
    result = {'items': cleaned, 'methodology': methodology.strip(), 'updated_at': time.time(),
              'kraken_catalog_fetched_at': pairs_time}
    with closing(cache.connect()) as db, db:
        db.execute('INSERT OR REPLACE INTO app_settings (key, value) VALUES (?, ?)', ('research_watchlist', json.dumps(result)))
        cache.store_watchlist_snapshot(db, result, result['updated_at'], 'update')
    return result
