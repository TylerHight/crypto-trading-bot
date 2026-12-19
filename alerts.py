"""Local one-shot Kraken price monitors; no exchange account or orders."""
import json
import threading
import time
from contextlib import closing
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import alert_rules
import cache
import kraken
import email_notifications
import alert_automation
from price import validate_product

CONFIRMATIONS = {'none', 'volume', 'momentum', 'btc_recovery', 'volume_momentum', 'volume_btc_recovery', 'volume_momentum_btc_recovery'}
CONFIRMATION_LABELS = {
    'none': 'price hold only', 'volume': '15-minute volume above the previous four-period average',
    'momentum': 'latest close above the close 15 minutes earlier',
    'btc_recovery': 'BTC-USD close above its close 60 minutes earlier',
    'volume_momentum': 'volume and 15-minute momentum',
    'volume_btc_recovery': 'volume and BTC 60-minute comparison',
    'volume_momentum_btc_recovery': 'volume, 15-minute momentum, and BTC 60-minute comparison',
}
POLL_SECONDS = 30
_worker_started = False
_worker_lock = threading.Lock()


def _validate(product, threshold, hold_minutes, confirmation, rationale):
    if not isinstance(product, str):
        raise ValueError('Enter a Kraken trading pair.')
    product = validate_product(product)
    try:
        value = Decimal(str(threshold))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError('Enter a positive price.') from None
    if not value.is_finite() or value <= 0 or value.adjusted() > 18 or value.adjusted() < -18:
        raise ValueError('Enter a positive finite price.')
    if type(hold_minutes) is not int or not 1 <= hold_minutes <= 120:
        raise ValueError('Hold duration must be from 1 to 120 minutes.')
    if confirmation not in CONFIRMATIONS:
        raise ValueError('Invalid confirmation rule.')
    if not isinstance(rationale, str) or len(rationale) > 1000:
        raise ValueError('Rationale must be text of at most 1000 characters.')
    kraken._pair(product)  # Reject unsupported pairs before persisting.
    return product, str(value), hold_minutes, confirmation, rationale.strip()


def create(product, threshold, hold_minutes, confirmation, rationale):
    product, threshold, hold_minutes, confirmation, rationale = _validate(product, threshold, hold_minutes, confirmation, rationale)
    now = time.time()
    with closing(cache.connect()) as db, db:
        cursor = db.execute('''INSERT INTO price_alerts(product, threshold, hold_minutes, confirmation, rationale,
            status, created_at, updated_at, monitoring_since) VALUES (?, ?, ?, ?, ?, 'monitoring', ?, ?, ?)''',
            (product, threshold, hold_minutes, confirmation, rationale, now, now, now))
        cache.record_alert_revision(db, cursor.lastrowid, 'created', now)
        return cursor.lastrowid


def edit(alert_id, product, threshold, hold_minutes, confirmation, rationale):
    if type(alert_id) is not int or alert_id < 1:
        raise ValueError('Invalid alert ID.')
    product, threshold, hold_minutes, confirmation, rationale = _validate(product, threshold, hold_minutes, confirmation, rationale)
    now = time.time()
    with closing(cache.connect()) as db, db:
        changed = db.execute("""UPDATE price_alerts SET product=?, threshold=?, hold_minutes=?, confirmation=?, rationale=?,
            status='monitoring', updated_at=?, monitoring_since=?, last_checked=NULL, last_error=NULL
            WHERE id=? AND status IN ('monitoring','data_unavailable')""",
            (product, threshold, hold_minutes, confirmation, rationale, now, now, alert_id)).rowcount
        if not changed:
            raise ValueError('Active alert not found.')
        cache.record_alert_revision(db, alert_id, 'edited', now)


def cancel(alert_id):
    if type(alert_id) is not int or alert_id < 1:
        raise ValueError('Invalid alert ID.')
    now = time.time()
    with closing(cache.connect()) as db, db:
        changed = db.execute("UPDATE price_alerts SET status='cancelled', updated_at=? WHERE id=? AND status IN ('monitoring', 'data_unavailable')", (now, alert_id)).rowcount
        if not changed:
            raise ValueError('Active alert not found.')
        cache.record_alert_revision(db, alert_id, 'cancelled', now)


def hide_triggered(alert_id):
    if type(alert_id) is not int or alert_id < 1:
        raise ValueError('Invalid alert ID.')
    now = time.time()
    with closing(cache.connect()) as db, db:
        changed = db.execute("UPDATE price_alerts SET hidden=1 WHERE id=? AND status='triggered' AND hidden=0", (alert_id,)).rowcount
        if not changed:
            raise ValueError('Triggered alert not found or already hidden.')
        cache.record_alert_revision(db, alert_id, 'hidden', now)


def snapshot():
    with closing(cache.connect()) as db:
        db.row_factory = __import__('sqlite3').Row
        rules = [dict(row) for row in db.execute('''SELECT a.*, (SELECT e.triggered_at FROM alert_events e
            WHERE e.alert_id=a.id ORDER BY e.id DESC LIMIT 1) AS triggered_at
            FROM price_alerts a WHERE a.hidden=0 ORDER BY a.id DESC LIMIT 200''')]
        events = [dict(row) for row in db.execute('SELECT e.*, a.hidden FROM alert_events e JOIN price_alerts a ON a.id=e.alert_id ORDER BY e.id DESC LIMIT 100')]
    return {'alerts': rules, 'events': events}


def fetch_candles(product):
    _, pair = kraken._pair(product)
    url = 'https://api.kraken.com/0/public/OHLC?' + urlencode({'pair': pair['key'], 'interval': 1})
    with urlopen(Request(url, headers={'Accept': 'application/json'}), timeout=20) as response:
        data = json.load(response)
    if data.get('error') or not isinstance(data.get('result'), dict):
        raise ValueError('Kraken candle request failed.')
    rows = next((v for k, v in data['result'].items() if k != 'last'), None)
    if not isinstance(rows, list):
        raise ValueError('Kraken candle data is missing.')
    return [{'start': int(row[0]), 'low': str(row[3]), 'close': str(row[4]), 'volume': str(row[6]), 'count': int(row[7])} for row in rows if len(row) >= 8]


def _recent(candles, now, count):
    end = int(now) // 60 * 60
    by_start = {c['start']: c for c in candles}
    expected = range(end - count * 60, end, 60)
    if any(ts not in by_start for ts in expected):
        return None
    return [by_start[ts] for ts in expected]


def confirmation_met(kind, candles, now, btc_candles=None):
    combinations = {'volume_momentum': ('volume', 'momentum'), 'volume_btc_recovery': ('volume', 'btc_recovery'),
                    'volume_momentum_btc_recovery': ('volume', 'momentum', 'btc_recovery')}
    if kind in combinations:
        results = [confirmation_met(part, candles, now, btc_candles) for part in combinations[kind]]
        return False if False in results else (None if None in results else True)
    if kind == 'none':
        return True
    if kind == 'volume':
        bars = _recent(candles, now, 75)
        if not bars:
            return None
        volumes = [Decimal(c['volume']) for c in bars]
        if any(not v.is_finite() or v < 0 for v in volumes):
            return None
        previous = sum(volumes[:60]) / 4
        return previous > 0 and sum(volumes[60:]) > previous
    if kind == 'momentum':
        bars = _recent(candles, now, 30)
        if not bars or any(c['count'] == 0 for c in bars):
            return None
        return Decimal(bars[-1]['close']) > Decimal(bars[14]['close'])
    if kind == 'btc_recovery':
        bars = _recent(btc_candles or [], now, 61)
        if not bars or any(c['count'] == 0 for c in bars):
            return None
        return Decimal(bars[-1]['close']) > Decimal(bars[0]['close'])
    raise ValueError('Unknown confirmation rule')


def evaluate(alert, candles, now, btc_candles=None):
    # A fully closed interval must start after monitoring began. This prevents
    # reusing data from before creation, restart, or an upstream outage.
    oldest_required = (int(now) // 60 * 60) - alert['hold_minutes'] * 60
    if oldest_required < alert['monitoring_since']:
        return {'state': 'monitoring', 'reason': 'waiting_for_observation'}
    hold = alert_rules.evaluate_hold(candles, alert['threshold'], alert['hold_minutes'], now)
    if hold['status'] == 'insufficient_data':
        return {'state': 'data_unavailable', 'reason': hold['reason']}
    if hold['status'] != 'held':
        return {'state': 'monitoring', 'reason': 'below_threshold'}
    confirmed = confirmation_met(alert['confirmation'], candles, now, btc_candles)
    if confirmed is None:
        return {'state': 'data_unavailable', 'reason': 'confirmation_data_missing'}
    return {'state': 'triggered' if confirmed else 'monitoring', 'reason': 'confirmed' if confirmed else 'confirmation_not_met'}


def _update(alert, result, now):
    with closing(cache.connect()) as db, db:
        if result['state'] == 'triggered':
            changed = db.execute("UPDATE price_alerts SET status='triggered', updated_at=?, last_checked=?, last_error=NULL WHERE id=? AND updated_at=? AND status IN ('monitoring','data_unavailable')", (now, now, alert['id'], alert['updated_at'])).rowcount
            if changed:
                message = f"{alert['product']} held above {alert['threshold']} for {alert['hold_minutes']} minutes; confirmation: {CONFIRMATION_LABELS[alert['confirmation']]}."
                event = db.execute('INSERT INTO alert_events(alert_id, product, threshold, message, triggered_at) VALUES (?, ?, ?, ?, ?)', (alert['id'], alert['product'], alert['threshold'], message, now))
                cache.record_alert_revision(db, alert['id'], 'triggered', now)
                email_notifications.enqueue(db, event.lastrowid, now)
                alert_automation.enqueue(db, event.lastrowid, now)
        else:
            db.execute("UPDATE price_alerts SET status=?, updated_at=?, last_checked=?, last_error=? WHERE id=? AND updated_at=? AND status IN ('monitoring','data_unavailable')", (result['state'], now, now, result['reason'] if result['state'] == 'data_unavailable' else None, alert['id'], alert['updated_at']))


def poll_once():
    with closing(cache.connect()) as db:
        db.row_factory = __import__('sqlite3').Row
        active = [dict(row) for row in db.execute("SELECT * FROM price_alerts WHERE status IN ('monitoring','data_unavailable')")]
    if not active:
        return
    markets = {row['product'] for row in active}
    if any('btc_recovery' in row['confirmation'] for row in active):
        markets.add('BTC-USD')
    data = {}
    for product in markets:
        try:
            data[product] = fetch_candles(product)
        except Exception:
            data[product] = None
    now = time.time()
    for alert in active:
        try:
            if data.get(alert['product']) is None:
                raise ValueError('Kraken data unavailable')
            result = evaluate(alert, data[alert['product']], now, data.get('BTC-USD'))
            _update(alert, result, now)
        except Exception:
            with closing(cache.connect()) as db, db:
                db.execute("UPDATE price_alerts SET status='data_unavailable', last_error='Kraken data unavailable', monitoring_since=?, last_checked=?, updated_at=? WHERE id=? AND updated_at=? AND status IN ('monitoring','data_unavailable')", (now, now, now, alert['id'], alert['updated_at']))


def start_worker():
    global _worker_started
    with _worker_lock:
        if _worker_started:
            return
        _worker_started = True
        now = time.time()
        with closing(cache.connect()) as db, db:
            db.execute("UPDATE price_alerts SET monitoring_since=?, status='monitoring', last_error=NULL WHERE status IN ('monitoring','data_unavailable')", (now,))
        def work():
            while True:
                try:
                    poll_once()
                except Exception:
                    pass
                time.sleep(POLL_SECONDS)
        threading.Thread(target=work, name='price-alert-monitor', daemon=True).start()
