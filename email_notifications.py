"""Local Gmail SMTP alert delivery with a persistent, bounded-retry outbox."""
import json
import re
import smtplib
import ssl
import threading
import time
from datetime import datetime, timezone
from contextlib import closing
from email.message import EmailMessage
from email.utils import formatdate

import keyring
import cache

SERVICE = 'spotlight-alert-email'
SETTINGS_KEY = 'alert_email_settings'
MAX_ATTEMPTS = 5
_worker_started = False
_worker_lock = threading.Lock()


def _address(value):
    if not isinstance(value, str) or len(value) > 254 or not re.fullmatch(r'[A-Za-z0-9.!#$%&\'*+/=?^_`{|}~-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}', value):
        raise ValueError('Enter a valid email address.')
    return value


def _settings(db):
    row = db.execute('SELECT value FROM app_settings WHERE key=?', (SETTINGS_KEY,)).fetchone()
    return json.loads(row[0]) if row else {'enabled': False, 'sender': '', 'recipient': ''}


def status():
    with closing(cache.connect()) as db:
        config = _settings(db)
        rows = db.execute('''SELECT status,attempts,updated_at,last_error,product,occurred_at,kind FROM (
            SELECT o.status,o.attempts,o.updated_at,o.last_error,e.product,e.triggered_at AS occurred_at,'alert' AS kind
            FROM alert_email_outbox o JOIN alert_events e ON e.id=o.event_id
            UNION ALL
            SELECT o.status,o.attempts,o.updated_at,o.last_error,p.product,
                   CASE WHEN o.kind='fill' THEN f.filled_at ELSE p.created_at END, o.kind
            FROM paper_email_outbox o LEFT JOIN paper_fills f ON o.kind='fill' AND f.id=o.reference_id
            JOIN paper_orders p ON p.id=CASE WHEN o.kind='fill' THEN f.order_id ELSE o.reference_id END
            ) ORDER BY updated_at DESC LIMIT 10''').fetchall()
    return {'enabled': bool(config['enabled']), 'sender': config['sender'], 'recipient': config['recipient'],
            'deliveries': [dict(zip(('status', 'attempts', 'updated_at', 'last_error', 'product', 'triggered_at', 'kind'), row)) for row in rows]}


def save(sender, recipient, password):
    sender, recipient = _address(sender.strip()), _address(recipient.strip())
    if not sender.lower().endswith(('@gmail.com', '@googlemail.com')):
        raise ValueError('Use a Gmail address for the sender.')
    if not isinstance(password, str) or len(password) > 256 or '\n' in password or '\r' in password:
        raise ValueError('Invalid Gmail app password.')
    if password and not password.replace(' ', ''):
        raise ValueError('Enter a Gmail app password.')
    try:
        if password:
            keyring.set_password(SERVICE, sender.lower(), password.replace(' ', ''))
        elif not keyring.get_password(SERVICE, sender.lower()):
            raise ValueError('Enter a Gmail app password.')
    except keyring.errors.KeyringError:
        raise RuntimeError('Could not access the system credential store.') from None
    config = {'enabled': True, 'sender': sender, 'recipient': recipient}
    with closing(cache.connect()) as db, db:
        db.execute('INSERT OR REPLACE INTO app_settings(key,value) VALUES (?,?)', (SETTINGS_KEY, json.dumps(config)))
    return status()


def disable():
    with closing(cache.connect()) as db, db:
        config = _settings(db)
        config['enabled'] = False
        db.execute('INSERT OR REPLACE INTO app_settings(key,value) VALUES (?,?)', (SETTINGS_KEY, json.dumps(config)))
    return status()


def retry_failed():
    now = time.time()
    with closing(cache.connect()) as db, db:
        if not _settings(db)['enabled']:
            raise ValueError('Enable email notifications before retrying.')
        db.execute("UPDATE alert_email_outbox SET status='pending', attempts=0, next_attempt=?, updated_at=?, last_error=NULL WHERE status='failed'", (now, now))
        db.execute("UPDATE paper_email_outbox SET status='pending', attempts=0, next_attempt=?, updated_at=?, last_error=NULL WHERE status='failed'", (now, now))
    return status()


def enqueue(db, event_id, now):
    config = _settings(db)
    if config['enabled']:
        db.execute('''INSERT OR IGNORE INTO alert_email_outbox
            (event_id,sender,recipient,status,next_attempt,updated_at) VALUES (?,?,?,'pending',?,?)''',
            (event_id, config['sender'], config['recipient'], now, now))


def enqueue_paper(db, kind, reference_id, now):
    if kind not in ('order', 'fill'):
        raise ValueError('Invalid paper email type.')
    config = _settings(db)
    if config['enabled']:
        db.execute('''INSERT OR IGNORE INTO paper_email_outbox
            (kind,reference_id,sender,recipient,status,next_attempt,updated_at)
            VALUES (?,?,?,?,'pending',?,?)''', (kind, reference_id, config['sender'], config['recipient'], now, now))


def _portfolio_text():
    try:
        import paper
        wallet = paper.snapshot()
        now = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        value = wallet['estimated_equity_usd']
        if value is None:
            return f'Portfolio value: unavailable at {now} because one or more position prices are stale. Cash: {wallet["cash_usd"]} USD.'
        return f'Estimated portfolio value: {value} USD at {now}, including {wallet["cash_usd"]} USD cash. Open positions use recent bids and estimated sale fees.'
    except Exception:
        return 'Portfolio value: unavailable at email delivery time.'


def _paper_message(db, kind, reference_id):
    db.row_factory = __import__('sqlite3').Row
    if kind == 'order':
        row = db.execute('SELECT * FROM paper_orders WHERE id=?', (reference_id,)).fetchone()
        if not row:
            raise ValueError('Paper order not found.')
        text = (f"Paper order #{row['id']} placed from alert event #{row['alert_event_id']}.\n"
                f"Market: {row['product']}\nEntry: {row['entry_type']} at {row['entry_price']} USD\n"
                f"Quantity: {row['quantity']}\nMaximum reserved: {row['budget']} USD\n"
                f"Stop-loss: {row['stop_loss']} USD\nTake-profit: {row['take_profit']} USD\n"
                f"Maximum hold: {row['max_hold_minutes']} minutes after fill\n"
                f"Strategy: {row['strategy'] or 'Not provided'}\nRationale: {row['rationale'] or 'Not provided'}\n"
                f"Current status: {row['status']}")
        return f"Spotlight paper order: {row['product']}", text
    row = db.execute('''SELECT f.*,o.product FROM paper_fills f JOIN paper_orders o ON o.id=f.order_id
                        WHERE f.id=?''', (reference_id,)).fetchone()
    if not row:
        raise ValueError('Paper fill not found.')
    when = datetime.fromtimestamp(row['filled_at'], timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
    text = (f"Paper {row['side'].upper()} filled for order #{row['order_id']} at {when}.\n"
            f"Market: {row['product']}\nQuantity: {row['quantity']}\nPrice: {row['price']} USD\n"
            f"Gross: {row['gross']} USD\nFee: {row['fee']} USD ({row['liquidity']})\nReason: {row['reason']}")
    return f"Spotlight paper {row['side']} fill: {row['product']}", text


def _send(sender, recipient, subject, text):
    try:
        password = keyring.get_password(SERVICE, sender.lower())
    except keyring.errors.KeyringError:
        raise RuntimeError('Credential store unavailable.') from None
    if not password:
        raise RuntimeError('Gmail app password missing.')
    message = EmailMessage()
    message['From'], message['To'], message['Subject'], message['Date'] = sender, recipient, subject, formatdate(localtime=True)
    message.set_content(text)
    with smtplib.SMTP_SSL('smtp.gmail.com', 465, timeout=15, context=ssl.create_default_context()) as smtp:
        smtp.login(sender, password)
        smtp.send_message(message)


def send_test():
    with closing(cache.connect()) as db:
        config = _settings(db)
    if not config['enabled']:
        raise ValueError('Save email settings before sending a test.')
    try:
        _send(config['sender'], config['recipient'], 'Spotlight: test alert email', 'This is a test of Spotlight alert email delivery.\n\n' + _portfolio_text())
    except (OSError, smtplib.SMTPException, RuntimeError):
        raise RuntimeError('Could not send the test email. Check the Gmail address, app password, and network connection.') from None
    return {'sent': True}


def deliver_pending(now=None):
    now = time.time() if now is None else now
    with closing(cache.connect()) as db:
        if not _settings(db)['enabled']:
            return
        db.row_factory = __import__('sqlite3').Row
        rows = db.execute('''SELECT o.*, e.product, e.message FROM alert_email_outbox o
            JOIN alert_events e ON e.id=o.event_id WHERE o.status='pending' AND o.next_attempt<=?
            ORDER BY o.id LIMIT 10''', (now,)).fetchall()
        paper_rows = db.execute("SELECT * FROM paper_email_outbox WHERE status='pending' AND next_attempt<=? ORDER BY id LIMIT 10", (now,)).fetchall()
    for table, row in [('alert_email_outbox', row) for row in rows] + [('paper_email_outbox', row) for row in paper_rows]:
        try:
            if table == 'alert_email_outbox':
                subject, text = f"Spotlight alert: {row['product']}", row['message']
            else:
                with closing(cache.connect()) as db:
                    subject, text = _paper_message(db, row['kind'], row['reference_id'])
            _send(row['sender'], row['recipient'], subject, f'{text}\n\n{_portfolio_text()}')
        except (OSError, smtplib.SMTPException, RuntimeError, ValueError):
            attempts = row['attempts'] + 1
            with closing(cache.connect()) as db, db:
                db.execute(f'''UPDATE {table} SET status=?, attempts=?, next_attempt=?, updated_at=?, last_error=?
                    WHERE id=? AND status='pending' ''', ('failed' if attempts >= MAX_ATTEMPTS else 'pending', attempts,
                    now + min(60 * 2 ** (attempts - 1), 900), now, 'Delivery failed; check Gmail settings and network.', row['id']))
        else:
            with closing(cache.connect()) as db, db:
                db.execute(f"UPDATE {table} SET status='sent', attempts=attempts+1, updated_at=?, last_error=NULL WHERE id=? AND status='pending'", (now, row['id']))


def start_worker():
    global _worker_started
    with _worker_lock:
        if _worker_started:
            return
        _worker_started = True
        def work():
            while True:
                try:
                    deliver_pending()
                except Exception:
                    pass
                time.sleep(10)
        threading.Thread(target=work, name='alert-email-delivery', daemon=True).start()
