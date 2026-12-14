"""Local Gmail SMTP alert delivery with a persistent, bounded-retry outbox."""
import json
import re
import smtplib
import ssl
import threading
import time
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
        rows = db.execute('''SELECT o.status, o.attempts, o.updated_at, o.last_error, e.product, e.triggered_at
            FROM alert_email_outbox o JOIN alert_events e ON e.id=o.event_id ORDER BY o.id DESC LIMIT 10''').fetchall()
    return {'enabled': bool(config['enabled']), 'sender': config['sender'], 'recipient': config['recipient'],
            'deliveries': [dict(zip(('status', 'attempts', 'updated_at', 'last_error', 'product', 'triggered_at'), row)) for row in rows]}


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
    return status()


def enqueue(db, event_id, now):
    config = _settings(db)
    if config['enabled']:
        db.execute('''INSERT OR IGNORE INTO alert_email_outbox
            (event_id,sender,recipient,status,next_attempt,updated_at) VALUES (?,?,?,'pending',?,?)''',
            (event_id, config['sender'], config['recipient'], now, now))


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
        _send(config['sender'], config['recipient'], 'Spotlight: test alert email', 'This is a test of Spotlight alert email delivery. No trade was placed.')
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
    for row in rows:
        try:
            _send(row['sender'], row['recipient'], f"Spotlight alert: {row['product']}",
                  f"{row['message']}\n\nThis is a local price monitor, not an order. Open Spotlight for details.")
        except (OSError, smtplib.SMTPException, RuntimeError):
            attempts = row['attempts'] + 1
            with closing(cache.connect()) as db, db:
                db.execute('''UPDATE alert_email_outbox SET status=?, attempts=?, next_attempt=?, updated_at=?, last_error=?
                    WHERE id=? AND status='pending' ''', ('failed' if attempts >= MAX_ATTEMPTS else 'pending', attempts,
                    now + min(60 * 2 ** (attempts - 1), 900), now, 'Delivery failed; check Gmail settings and network.', row['id']))
        else:
            with closing(cache.connect()) as db, db:
                db.execute("UPDATE alert_email_outbox SET status='sent', attempts=attempts+1, updated_at=?, last_error=NULL WHERE id=? AND status='pending'", (now, row['id']))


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
