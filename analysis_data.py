"""Bounded, parameterized queries for data saved in SQLite."""
from contextlib import closing

import cache
from price import validate_product

GRANULARITIES = {"ONE_MINUTE", "FIVE_MINUTE", "ONE_HOUR"}


def inventory():
    with closing(cache.connect()) as db:
        snapshots = db.execute("SELECT product_id, COUNT(*), MIN(fetched_at), MAX(fetched_at) FROM price_snapshots GROUP BY product_id ORDER BY product_id LIMIT 100").fetchall()
        candles = db.execute("SELECT product_id, granularity, COUNT(*), MIN(start), MAX(start), MAX(fetched_at) FROM candles GROUP BY product_id, granularity ORDER BY product_id, granularity LIMIT 100").fetchall()
        kraken_snapshots = db.execute("SELECT product_id, COUNT(*), MIN(fetched_at), MAX(fetched_at) FROM kraken_snapshots GROUP BY product_id ORDER BY product_id LIMIT 100").fetchall()
        kraken_candles = db.execute("SELECT product_id, granularity, COUNT(*), MIN(start), MAX(start), MAX(fetched_at) FROM kraken_candles GROUP BY product_id, granularity ORDER BY product_id, granularity LIMIT 100").fetchall()
    return {"source": "local SQLite database", "time_format": "Unix seconds UTC",
            "snapshots": [dict(zip(("product_id", "count", "earliest_fetched_at", "latest_fetched_at"), row)) for row in snapshots],
            "candle_series": [dict(zip(("product_id", "granularity", "count", "earliest_start", "latest_start", "latest_fetched_at"), row)) for row in candles],
            "kraken_snapshots": [dict(zip(("product_id", "count", "earliest_fetched_at", "latest_fetched_at"), row)) for row in kraken_snapshots],
            "kraken_candle_series": [dict(zip(("product_id", "granularity", "count", "earliest_start", "latest_start", "latest_fetched_at"), row)) for row in kraken_candles],
            "note_on_legacy": "snapshots and candle_series without a Kraken prefix contain older Coinbase data.",
            "note": "Only previously retrieved data is available. Coverage can contain gaps; timestamps are not a completeness guarantee."}


def query(kind, product, granularity, start, end, limit, exchange='Coinbase'):
    product = validate_product(product)
    if kind not in ("snapshots", "candles"):
        raise ValueError("Invalid data type")
    if exchange not in ('Kraken', 'Coinbase'):
        raise ValueError('Invalid exchange')
    if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 200:
        raise ValueError("Limit must be between 1 and 200")
    if any(value is not None and (not isinstance(value, int) or isinstance(value, bool) or not 0 <= value <= 253402300799) for value in (start, end)) or (start is not None and end is not None and start >= end):
        raise ValueError("Start and end must be valid Unix seconds, with start before end")
    if kind == "candles" and granularity not in GRANULARITIES:
        raise ValueError("Select a supported candle granularity")
    if kind == "snapshots" and granularity is not None:
        raise ValueError("Snapshot queries must not specify granularity")
    table, timestamp = (('kraken_candles' if exchange == 'Kraken' else 'candles'), 'start') if kind == 'candles' else (('kraken_snapshots' if exchange == 'Kraken' else 'price_snapshots'), 'fetched_at')
    columns = ("product_id", "granularity", "start", "open", "high", "low", "close", "volume", "fetched_at") if kind == "candles" else (("product_id", "fetched_at", "price", "quote_currency") if exchange == 'Kraken' else ("product_id", "fetched_at", "price", "base_currency", "quote_currency", "change_24h", "volume_24h"))
    conditions = ["product_id = ?"]
    params = [product]
    if kind == "candles":
        conditions.append("granularity = ?")
        params.append(granularity)
    if start is not None:
        conditions.append(f"{timestamp} >= ?")
        params.append(start)
    if end is not None:
        conditions.append(f"{timestamp} < ?")
        params.append(end)
    params.append(limit + 1)
    with closing(cache.connect()) as db:
        rows = db.execute(f"SELECT {', '.join(columns)} FROM {table} WHERE {' AND '.join(conditions)} ORDER BY {timestamp} DESC LIMIT ?", params).fetchall()
    return {"source": f"local SQLite database; {exchange} data", "time_format": "Unix seconds UTC", "kind": kind,
            "product_id": product, "granularity": granularity, "truncated": len(rows) > limit,
            "rows": [dict(zip(columns, row)) for row in rows[:limit]],
            "note": "Newest first; only retrieved data is stored and coverage may have gaps. Latest candle may be incomplete."}
