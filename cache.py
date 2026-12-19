"""Small persistent cache for exchange responses, with explicit expiry."""
import json
import sqlite3
import time
import threading
from contextlib import closing
from pathlib import Path

DB_PATH = Path(__file__).resolve().parent / "market_data.sqlite3"
DEFAULT_PAPER_START = '20'
_lock = threading.Lock()
_initialized = set()


def _store_data(db, key, payload, fetched_at):
    if key.startswith('kraken_quote:'):
        if isinstance(payload, dict) and payload.get('product_id') and payload.get('price'):
            db.execute('INSERT OR IGNORE INTO kraken_snapshots (product_id, fetched_at, price, quote_currency) VALUES (?, ?, ?, ?)',
                       (payload['product_id'], fetched_at, payload['price'], payload['quote_currency_id']))
    elif key.startswith('kraken_history:'):
        if not isinstance(payload, dict) or not isinstance(payload.get('candles'), list):
            return
        rows = [(payload['product_id'], payload['granularity'], int(c['start']), c['open'], c['high'], c['low'], c['close'], c['volume'], fetched_at)
                for c in payload['candles']]
        db.executemany('''INSERT INTO kraken_candles (product_id, granularity, start, open, high, low, close, volume, fetched_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(product_id, granularity, start) DO UPDATE SET
            open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, volume=excluded.volume, fetched_at=excluded.fetched_at
            WHERE excluded.fetched_at >= kraken_candles.fetched_at''', rows)
    elif key.startswith("product:"):
        if not isinstance(payload, dict) or not all(payload.get(field) for field in ("product_id", "price", "quote_currency_id")):
            return
        db.execute("""INSERT OR IGNORE INTO price_snapshots
            (product_id, fetched_at, price, base_currency, quote_currency, change_24h, volume_24h)
            VALUES (?, ?, ?, ?, ?, ?, ?)""", (payload["product_id"], fetched_at, str(payload["price"]),
            payload.get("base_currency_id"), payload["quote_currency_id"],
            payload.get("price_percentage_change_24h"), payload.get("volume_24h")))
    elif key.startswith("candles:") and isinstance(payload, dict):
        product, granularity, candles = payload.get("product_id"), payload.get("granularity"), payload.get("candles")
        if not product or not granularity or not isinstance(candles, list):
            return
        rows = []
        for candle in candles:
            if not isinstance(candle, dict) or not all(candle.get(field) is not None for field in ("start", "open", "high", "low", "close", "volume")):
                continue
            try:
                start = int(candle["start"])
            except (TypeError, ValueError, OverflowError):
                continue
            rows.append((product, granularity, start, *(str(candle[field]) for field in ("open", "high", "low", "close", "volume")), fetched_at))
        db.executemany("""INSERT INTO candles
            (product_id, granularity, start, open, high, low, close, volume, fetched_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(product_id, granularity, start) DO UPDATE SET
            open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close,
            volume=excluded.volume, fetched_at=excluded.fetched_at
            WHERE excluded.fetched_at >= candles.fetched_at""", rows)


def store_watchlist_snapshot(db, watchlist, recorded_at, origin):
    cursor = db.execute('''INSERT INTO watchlist_history
        (recorded_at, updated_at, methodology, kraken_catalog_fetched_at, origin)
        VALUES (?, ?, ?, ?, ?)''', (recorded_at, watchlist.get('updated_at'), watchlist.get('methodology', ''),
                                   watchlist.get('kraken_catalog_fetched_at'), origin))
    for rank, item in enumerate(watchlist.get('items', []), 1):
        db.execute('''INSERT INTO watchlist_history_items
            (snapshot_id, rank, symbol, name, thesis, risk, sources, kraken_pairs)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)''', (cursor.lastrowid, rank, item.get('symbol', ''), item.get('name', ''),
            item.get('thesis', ''), item.get('risk', ''), json.dumps(item.get('sources', [])), json.dumps(item.get('kraken_pairs', []))))


def record_alert_revision(db, alert_id, action, recorded_at):
    db.execute('''INSERT INTO alert_history
        (alert_id, action, recorded_at, product, threshold, hold_minutes, confirmation, rationale, status)
        SELECT id, ?, ?, product, threshold, hold_minutes, confirmation, rationale, status
        FROM price_alerts WHERE id = ?''', (action, recorded_at, alert_id))


def initialize():
    """Create analysis tables and migrate the existing cache once, atomically."""
    path = str(Path(DB_PATH).resolve())
    with _lock:
        if path in _initialized and Path(path).exists():
            return
        with closing(sqlite3.connect(path, timeout=10)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS market_cache (cache_key TEXT PRIMARY KEY, fetched_at REAL NOT NULL, payload TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY)")
            db.execute("""CREATE TABLE IF NOT EXISTS price_snapshots (
                product_id TEXT NOT NULL, fetched_at REAL NOT NULL, price TEXT NOT NULL,
                base_currency TEXT, quote_currency TEXT NOT NULL, change_24h TEXT, volume_24h TEXT,
                PRIMARY KEY (product_id, fetched_at))""")
            db.execute("""CREATE TABLE IF NOT EXISTS candles (
                product_id TEXT NOT NULL, granularity TEXT NOT NULL, start INTEGER NOT NULL,
                open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL,
                volume TEXT NOT NULL, fetched_at REAL NOT NULL,
                PRIMARY KEY (product_id, granularity, start))""")
            db.execute("""CREATE TABLE IF NOT EXISTS conversations (
                id TEXT PRIMARY KEY, title TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS chat_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT, conversation_id TEXT NOT NULL,
                role TEXT NOT NULL CHECK(role IN ('user', 'assistant')), content TEXT NOT NULL,
                created_at REAL NOT NULL, model TEXT,
                FOREIGN KEY(conversation_id) REFERENCES conversations(id) ON DELETE CASCADE)""")
            db.execute("CREATE INDEX IF NOT EXISTS chat_messages_conversation ON chat_messages(conversation_id, id)")
            db.execute("CREATE TABLE IF NOT EXISTS app_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            db.execute("""CREATE TABLE IF NOT EXISTS paper_orders (
                id INTEGER PRIMARY KEY, product TEXT NOT NULL, quantity TEXT NOT NULL,
                entry_type TEXT NOT NULL, entry_price TEXT NOT NULL, budget TEXT NOT NULL,
                stop_loss TEXT, take_profit TEXT, status TEXT NOT NULL, created_at REAL NOT NULL,
                updated_at REAL NOT NULL, resting INTEGER NOT NULL DEFAULT 0, exit_reason TEXT,
                detail TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS paper_fills (
                id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL REFERENCES paper_orders(id),
                side TEXT NOT NULL, quantity TEXT NOT NULL, price TEXT NOT NULL, gross TEXT NOT NULL,
                fee TEXT NOT NULL, liquidity TEXT NOT NULL, reason TEXT NOT NULL, filled_at REAL NOT NULL,
                UNIQUE(order_id, side))""")
            db.execute("""CREATE TABLE IF NOT EXISTS paper_marks (
                product TEXT PRIMARY KEY, bid TEXT NOT NULL, observed_at REAL NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS paper_portfolio_values (
                id INTEGER PRIMARY KEY, recorded_at REAL NOT NULL, cash_usd TEXT NOT NULL,
                assets_usd TEXT NOT NULL, total_usd TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS paper_cash_adjustments (
                id INTEGER PRIMARY KEY, amount TEXT NOT NULL, recorded_at REAL NOT NULL,
                after_fill_id INTEGER NOT NULL)""")
            columns = {row[1] for row in db.execute('PRAGMA table_info(paper_orders)')}
            for name in ('strategy', 'rationale'):
                if name not in columns:
                    db.execute(f'ALTER TABLE paper_orders ADD COLUMN {name} TEXT')
            if 'alert_event_id' not in columns:
                db.execute('ALTER TABLE paper_orders ADD COLUMN alert_event_id INTEGER')
            if 'max_hold_minutes' not in columns:
                db.execute('ALTER TABLE paper_orders ADD COLUMN max_hold_minutes INTEGER')
            if 'exit_at' not in columns:
                db.execute('ALTER TABLE paper_orders ADD COLUMN exit_at REAL')
            db.execute('CREATE UNIQUE INDEX IF NOT EXISTS paper_order_alert_event ON paper_orders(alert_event_id) WHERE alert_event_id IS NOT NULL')
            db.execute('''CREATE TABLE IF NOT EXISTS paper_order_events (
                id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL REFERENCES paper_orders(id),
                event TEXT NOT NULL, status TEXT NOT NULL, exit_reason TEXT, resting INTEGER NOT NULL,
                detail TEXT, recorded_at REAL NOT NULL)''')
            db.execute('''CREATE TABLE IF NOT EXISTS paper_fill_context (
                fill_id INTEGER PRIMARY KEY REFERENCES paper_fills(id), observed_at REAL NOT NULL,
                last_price TEXT NOT NULL, asks TEXT NOT NULL, bids TEXT NOT NULL,
                fee_rate TEXT NOT NULL, source TEXT NOT NULL)''')
            db.execute('''CREATE TRIGGER IF NOT EXISTS paper_order_created AFTER INSERT ON paper_orders
                BEGIN INSERT INTO paper_order_events(order_id,event,status,exit_reason,resting,detail,recorded_at)
                VALUES (NEW.id,'created',NEW.status,NEW.exit_reason,NEW.resting,NEW.detail,NEW.created_at); END''')
            db.execute('''CREATE TRIGGER IF NOT EXISTS paper_order_updated AFTER UPDATE ON paper_orders
                WHEN OLD.status IS NOT NEW.status OR OLD.exit_reason IS NOT NEW.exit_reason
                  OR OLD.resting IS NOT NEW.resting OR OLD.detail IS NOT NEW.detail
                BEGIN INSERT INTO paper_order_events(order_id,event,status,exit_reason,resting,detail,recorded_at)
                VALUES (NEW.id,'changed',NEW.status,NEW.exit_reason,NEW.resting,NEW.detail,NEW.updated_at); END''')
            if not db.execute("SELECT 1 FROM schema_migrations WHERE name='paper_analytics_v1'").fetchone():
                db.execute('''INSERT INTO paper_order_events(order_id,event,status,exit_reason,resting,detail,recorded_at)
                    SELECT id,'baseline',status,exit_reason,resting,detail,? FROM paper_orders''', (time.time(),))
                db.execute("INSERT INTO schema_migrations(name) VALUES ('paper_analytics_v1')")
            if not db.execute("SELECT 1 FROM schema_migrations WHERE name='paper_start_cash_v1'").fetchone():
                existing = any(db.execute(f'SELECT 1 FROM {table} LIMIT 1').fetchone()
                               for table in ('paper_orders', 'paper_fills', 'paper_cash_adjustments'))
                initial = '10000' if existing else DEFAULT_PAPER_START
                db.execute("INSERT OR IGNORE INTO app_settings(key,value) VALUES ('paper_start_cash',?)", (initial,))
                db.execute("INSERT INTO schema_migrations(name) VALUES ('paper_start_cash_v1')")
            db.execute('''CREATE TABLE IF NOT EXISTS kraken_snapshots (product_id TEXT NOT NULL, fetched_at REAL NOT NULL,
                price TEXT NOT NULL, quote_currency TEXT NOT NULL, PRIMARY KEY(product_id, fetched_at))''')
            db.execute('''CREATE TABLE IF NOT EXISTS kraken_candles (product_id TEXT NOT NULL, granularity TEXT NOT NULL,
                start INTEGER NOT NULL, open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL,
                close TEXT NOT NULL, volume TEXT NOT NULL, fetched_at REAL NOT NULL,
                PRIMARY KEY(product_id, granularity, start))''')
            db.execute('''CREATE TABLE IF NOT EXISTS price_alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT, product TEXT NOT NULL, threshold TEXT NOT NULL,
                hold_minutes INTEGER NOT NULL, confirmation TEXT NOT NULL, rationale TEXT NOT NULL,
                status TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
                monitoring_since REAL NOT NULL, last_checked REAL, last_error TEXT)''')
            if 'hidden' not in {row[1] for row in db.execute('PRAGMA table_info(price_alerts)')}:
                db.execute('ALTER TABLE price_alerts ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0')
            db.execute('''CREATE TABLE IF NOT EXISTS alert_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, alert_id INTEGER NOT NULL,
                product TEXT NOT NULL, threshold TEXT NOT NULL, message TEXT NOT NULL,
                triggered_at REAL NOT NULL, FOREIGN KEY(alert_id) REFERENCES price_alerts(id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS alert_ai_jobs (
                event_id INTEGER PRIMARY KEY REFERENCES alert_events(id), conversation_id TEXT NOT NULL,
                status TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL,
                model TEXT, order_id INTEGER REFERENCES paper_orders(id), error TEXT)''')
            db.execute('''CREATE TABLE IF NOT EXISTS alert_email_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER NOT NULL UNIQUE,
                sender TEXT NOT NULL, recipient TEXT NOT NULL, status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, next_attempt REAL NOT NULL,
                updated_at REAL NOT NULL, last_error TEXT,
                FOREIGN KEY(event_id) REFERENCES alert_events(id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS paper_email_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, reference_id INTEGER NOT NULL,
                sender TEXT NOT NULL, recipient TEXT NOT NULL, status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, next_attempt REAL NOT NULL,
                updated_at REAL NOT NULL, last_error TEXT, UNIQUE(kind,reference_id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS watchlist_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at REAL NOT NULL, updated_at REAL,
                methodology TEXT NOT NULL, kraken_catalog_fetched_at REAL, origin TEXT NOT NULL)''')
            db.execute('''CREATE TABLE IF NOT EXISTS watchlist_history_items (
                snapshot_id INTEGER NOT NULL, rank INTEGER NOT NULL, symbol TEXT NOT NULL, name TEXT NOT NULL,
                thesis TEXT NOT NULL, risk TEXT NOT NULL, sources TEXT NOT NULL, kraken_pairs TEXT NOT NULL,
                PRIMARY KEY(snapshot_id, rank), FOREIGN KEY(snapshot_id) REFERENCES watchlist_history(id))''')
            db.execute('''CREATE TABLE IF NOT EXISTS alert_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT, alert_id INTEGER NOT NULL, action TEXT NOT NULL,
                recorded_at REAL NOT NULL, product TEXT NOT NULL, threshold TEXT NOT NULL,
                hold_minutes INTEGER NOT NULL, confirmation TEXT NOT NULL, rationale TEXT NOT NULL, status TEXT NOT NULL,
                FOREIGN KEY(alert_id) REFERENCES price_alerts(id))''')
            db.execute('CREATE INDEX IF NOT EXISTS alert_history_alert ON alert_history(alert_id, id)')
            if not db.execute("SELECT 1 FROM schema_migrations WHERE name = ?", ('research_alert_history_v1',)).fetchone():
                now = time.time()
                row = db.execute("SELECT value FROM app_settings WHERE key = 'research_watchlist'").fetchone()
                if row:
                    try:
                        current = json.loads(row[0])
                        if isinstance(current, dict) and isinstance(current.get('items'), list) and all(isinstance(item, dict) for item in current['items']):
                            store_watchlist_snapshot(db, current, now, 'baseline')
                    except (ValueError, TypeError):
                        pass
                for (alert_id,) in db.execute('SELECT id FROM price_alerts').fetchall():
                    record_alert_revision(db, alert_id, 'baseline', now)
                db.execute('INSERT INTO schema_migrations (name) VALUES (?)', ('research_alert_history_v1',))
            if not db.execute("SELECT 1 FROM schema_migrations WHERE name = ?", ("cache_to_market_tables_v1",)).fetchone():
                for key, fetched_at, raw in db.execute("SELECT cache_key, fetched_at, payload FROM market_cache").fetchall():
                    try:
                        payload = json.loads(raw)
                        _store_data(db, key, payload, fetched_at)
                    except (ValueError, TypeError, KeyError):
                        continue
                db.execute("INSERT INTO schema_migrations (name) VALUES (?)", ("cache_to_market_tables_v1",))
        _initialized.add(path)


def connect():
    initialize()
    db = sqlite3.connect(DB_PATH, timeout=10)
    db.execute("PRAGMA foreign_keys = ON")
    return db


def get(key, ttl):
    with closing(connect()) as db:
        row = db.execute("SELECT fetched_at, payload FROM market_cache WHERE cache_key = ?", (key,)).fetchone()
    if row and 0 <= time.time() - row[0] < ttl:
        return json.loads(row[1]), row[0]
    return None


def put(key, payload, fetched_at=None):
    if fetched_at is None:
        fetched_at = time.time()
    with closing(connect()) as db, db:
        db.execute("INSERT OR REPLACE INTO market_cache (cache_key, fetched_at, payload) VALUES (?, ?, ?)", (key, fetched_at, json.dumps(payload)))
        _store_data(db, key, payload, fetched_at)
    return fetched_at
