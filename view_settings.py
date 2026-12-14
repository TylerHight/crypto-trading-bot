"""Persist the last selected market and chart window."""
import json
import re
from contextlib import closing

import cache
from price import validate_product


def get():
    with closing(cache.connect()) as db:
        row = db.execute('SELECT value FROM app_settings WHERE key = ?', ('market_view',)).fetchone()
    return json.loads(row[0]) if row else {'product': 'BTC-USD', 'window': '24h'}


def save(product, window):
    if not isinstance(product, str):
        raise ValueError('Invalid product')
    product = validate_product(product)
    if window not in ('1h', '24h', '7d'):
        raise ValueError('Invalid window')
    value = {'product': product, 'window': window}
    with closing(cache.connect()) as db, db:
        db.execute('INSERT OR REPLACE INTO app_settings(key, value) VALUES (?, ?)', ('market_view', json.dumps(value)))
    return value


def get_model():
    with closing(cache.connect()) as db:
        row = db.execute('SELECT value FROM app_settings WHERE key = ?', ('selected_chat_model',)).fetchone()
    return row[0] if row else ''


def save_model(model):
    if not isinstance(model, str) or not re.fullmatch(r'[A-Za-z0-9._:-]{1,128}', model):
        raise ValueError('Invalid model')
    with closing(cache.connect()) as db, db:
        db.execute('INSERT OR REPLACE INTO app_settings(key, value) VALUES (?, ?)', ('selected_chat_model', model))
    return model
