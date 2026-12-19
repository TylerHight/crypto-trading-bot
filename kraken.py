"""Public Kraken market discovery; no account or trading access required."""
import json
import time
from contextlib import closing
from decimal import Decimal, InvalidOperation
from urllib.request import Request, urlopen
from urllib.parse import urlencode

import cache
from price import validate_product

WINDOWS = {'1h': (3600, 1, 'ONE_MINUTE'), '24h': (86400, 5, 'FIVE_MINUTE'), '7d': (604800, 60, 'ONE_HOUR')}


def _fetch(endpoint, ttl=60):
    key = 'kraken:' + endpoint
    cached = cache.get(key, ttl)
    if cached:
        return cached[0], cached[1], True
    request = Request('https://api.kraken.com/0/public/' + endpoint, headers={'Accept': 'application/json'})
    with urlopen(request, timeout=25) as response:
        data = json.load(response)
    if data.get('error') or not isinstance(data.get('result'), dict):
        raise ValueError('Kraken market data is unavailable.')
    result = data['result']
    fetched = cache.put(key, result)
    return result, fetched, False


def catalog():
    pairs, fetched, cached = _fetch('AssetPairs')
    result = []
    for key, pair in pairs.items():
        name = pair.get('wsname', '')
        if pair.get('status') == 'online' and name.count('/') == 1:
            base, quote = name.split('/')
            result.append({'key': key, 'pair': name, 'base': base, 'quote': quote,
                           **{field: pair[field] for field in ('lot_decimals', 'tick_size', 'ordermin', 'costmin') if field in pair}})
    return result, fetched, cached


def screen(search, quote, sort, offset, limit):
    if not isinstance(search, str) or len(search) > 80 or not isinstance(quote, str) or len(quote) > 15:
        raise ValueError('Invalid market filter.')
    if sort not in ('trades', 'change', 'symbol') or type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError('Invalid pagination or sort.')
    pairs, pairs_time, _ = catalog()
    ticker, ticker_time, _ = _fetch('Ticker')
    items = []
    search_key = search.upper().replace('BTC/', 'XBT/').replace('DOGE/', 'XDG/')
    if search_key == 'BTC':
        search_key = 'XBT'
    elif search_key == 'DOGE':
        search_key = 'XDG'
    for pair in pairs:
        if search_key not in pair['pair'].upper() or (quote and quote.upper() != pair['quote'].upper()):
            continue
        data = ticker.get(pair['key'])
        if not data:
            continue
        try:
            last, opening = Decimal(data['c'][0]), Decimal(data['o'])
            change = (last - opening) / opening * 100 if opening else None
            volume = Decimal(data['v'][1])
            trades = int(data['t'][1])
        except (KeyError, IndexError, TypeError, ValueError, InvalidOperation, ZeroDivisionError):
            continue
        if not all(value.is_finite() for value in (last, opening, volume)) or (change is not None and not change.is_finite()):
            continue
        items.append({'pair': pair['pair'], 'last': str(last), 'change_since_utc_open_pct': str(round(change, 2)) if change is not None else None,
                      'base_volume_24h': str(volume), 'trades_24h': trades})
    if sort == 'trades':
        items.sort(key=lambda x: (-x['trades_24h'], x['pair']))
    elif sort == 'change':
        items.sort(key=lambda x: (x['change_since_utc_open_pct'] is None, -Decimal(x['change_since_utc_open_pct'] or '0'), x['pair']))
    else:
        items.sort(key=lambda x: x['pair'])
    return {'source': 'Kraken public spot markets', 'pairs_fetched_at': pairs_time, 'ticker_fetched_at': ticker_time,
            'total_matching_pairs': len(items), 'offset': offset, 'next_offset': offset + limit if offset + limit < len(items) else None,
            'markets': items[offset:offset + limit], 'note': 'Kraken online spot catalog screened, not all crypto. Change compares last price with Kraken opening price since 00:00 UTC, not a rolling 24-hour change. Pairs without ticker data omitted; availability can vary by region. Sort is not a recommendation.'}


def symbol_matches(symbol, pairs):
    symbol = symbol.upper().strip()
    aliases = {'BTC': 'XBT', 'DOGE': 'XDG'}
    variants = {symbol, aliases.get(symbol, symbol)}
    return sorted(p['pair'] for p in pairs if p['base'].upper() in variants)


def _pair(product):
    product = validate_product(product)
    base, quote = product.split('-')
    aliases = {'BTC': 'XBT', 'DOGE': 'XDG'}
    variants = {base, aliases.get(base, base)}
    pairs, _, _ = catalog()
    matches = [p for p in pairs if p['base'] in variants and p['quote'] == quote]
    if not matches:
        raise ValueError('Pair not found in Kraken online spot markets.')
    return product, matches[0]


def product_data(product):
    product, pair = _pair(product)
    key = f'kraken_quote:{product}'
    cached = cache.get(key, 15)
    if cached:
        data, fetched = cached
    else:
        tickers, ticker_fetched, _ = _fetch('Ticker', 15)
        ticker = tickers.get(pair['key'])
        if not ticker:
            raise ValueError('Kraken ticker unavailable for this pair.')
        data = {'product_id': product, 'base_currency_id': product.split('-')[0], 'quote_currency_id': pair['quote'],
                'price': ticker['c'][0], 'source': 'Kraken', 'kraken_pair': pair['pair']}
        fetched = cache.put(key, data, fetched_at=ticker_fetched)
    return {**data, 'fetched_at': fetched, 'cached': bool(cached)}


def paper_market(product):
    """Fresh public trade price and displayed depth for a paper fill."""
    _, pair = _pair(product)
    observed = time.time()
    snapshots = []
    for endpoint, params in [('Ticker', {'pair': pair['key']}), ('Depth', {'pair': pair['key'], 'count': 25})]:
        request = Request('https://api.kraken.com/0/public/' + endpoint + '?' + urlencode(params),
                          headers={'Accept': 'application/json', 'Cache-Control': 'no-cache'})
        with urlopen(request, timeout=8) as response:
            body = json.load(response)
        if body.get('error') or not body.get('result'):
            raise ValueError('Kraken paper-trading market data is unavailable.')
        snapshots.append(next(iter(body['result'].values())))
    ticker, depth = snapshots
    return observed, Decimal(ticker['c'][0]), depth['asks'], depth['bids']


def history_data(product, window):
    product, pair = _pair(product)
    if window not in WINDOWS:
        raise ValueError('Window must be 1h, 24h, or 7d')
    key = f'kraken_history:{product}:{window}'
    cached = cache.get(key, 60)
    if cached:
        data, fetched = cached
    else:
        duration, interval, granularity = WINDOWS[window]
        params = urlencode({'pair': pair['key'], 'interval': interval})
        request = Request('https://api.kraken.com/0/public/OHLC?' + params, headers={'Accept': 'application/json'})
        with urlopen(request, timeout=25) as response:
            result = json.load(response)
        if result.get('error') or not isinstance(result.get('result'), dict):
            raise ValueError('Kraken candle data unavailable.')
        series = next((v for k, v in result['result'].items() if k != 'last'), None)
        if not isinstance(series, list):
            raise ValueError('Kraken candle data unavailable.')
        start = time.time() - duration
        candles = [{'start': str(row[0]), 'open': str(row[1]), 'high': str(row[2]), 'low': str(row[3]),
                    'close': str(row[4]), 'volume': str(row[6])} for row in series if len(row) >= 7 and int(row[0]) >= start]
        data = {'product_id': product, 'window': window, 'granularity': granularity,
                'candles': candles, 'source': 'Kraken', 'kraken_pair': pair['pair']}
        fetched = cache.put(key, data)
    return {**data, 'fetched_at': fetched, 'cached': bool(cached)}


def history_around(product, window, timestamp):
    product = validate_product(product)
    if window not in WINDOWS or not isinstance(timestamp, (int, float)) or not 0 < timestamp <= time.time() + 60:
        raise ValueError('Invalid historical chart request.')
    duration, _, preferred = WINDOWS[window]
    if time.time() - timestamp <= duration:
        try:
            history_data(product, window)
        except (OSError, ValueError, KeyError):
            pass
    choices = [preferred] + [g for g in ('ONE_MINUTE', 'FIVE_MINUTE', 'ONE_HOUR') if g != preferred]
    intervals = {'ONE_MINUTE': 60, 'FIVE_MINUTE': 300, 'ONE_HOUR': 3600}
    with closing(cache.connect()) as db:
        db.row_factory = __import__('sqlite3').Row
        for granularity in choices:
            interval = intervals[granularity]
            radius = max(duration / 2, interval * 2)
            start, end = timestamp - radius, timestamp + radius
            rows = db.execute('''SELECT start,open,high,low,close,volume,fetched_at FROM kraken_candles
                WHERE product_id=? AND granularity=? AND start>=? AND start<=? ORDER BY start LIMIT 800''',
                (product, granularity, start, end)).fetchall()
            if len(rows) >= 2 and any(row['start'] <= timestamp <= row['start'] + interval for row in rows):
                return {'product_id': product, 'window': window, 'granularity': granularity,
                        'candles': [dict(row) for row in rows], 'fetched_at': max(row['fetched_at'] for row in rows),
                        'cached': True, 'historical': True}
    raise ValueError('No saved price candles cover this alert time. Historical data may not have been collected.')
