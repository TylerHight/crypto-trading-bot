"""Process new alert events with the assistant and a single linked paper order."""
import logging
import sqlite3
import threading
import time
import uuid
from contextlib import closing

import cache
import conversations
import paper
import view_settings

_worker = None
_lock = threading.Lock()


def enqueue(db, event_id, now):
    setting = db.execute("SELECT value FROM app_settings WHERE key='alert_ai_enabled'").fetchone()
    if setting and setting[0] == '0':
        return
    db.execute('''INSERT OR IGNORE INTO alert_ai_jobs(event_id,conversation_id,status,created_at,updated_at)
                  VALUES (?,?,'pending',?,?)''', (event_id, str(uuid.uuid4()), now, now))


def status():
    with closing(cache.connect()) as db:
        db.row_factory = sqlite3.Row
        setting = db.execute("SELECT value FROM app_settings WHERE key='alert_ai_enabled'").fetchone()
        rows = db.execute('''SELECT j.*,e.product,e.threshold,e.triggered_at FROM alert_ai_jobs j
            JOIN alert_events e ON e.id=j.event_id ORDER BY j.event_id DESC LIMIT 50''').fetchall()
    return {'enabled': not setting or setting[0] != '0', 'jobs': [dict(row) for row in rows]}


def set_enabled(enabled):
    if type(enabled) is not bool:
        raise ValueError('Invalid automation setting.')
    with closing(cache.connect()) as db, db:
        db.execute("INSERT OR REPLACE INTO app_settings(key,value) VALUES ('alert_ai_enabled',?)", ('1' if enabled else '0',))
    return status()


def retry(event_id):
    if type(event_id) is not int or event_id < 1:
        raise ValueError('Invalid event ID.')
    with closing(cache.connect()) as db, db:
        if not db.execute("UPDATE alert_ai_jobs SET status='pending',error=NULL,updated_at=? WHERE event_id=? AND status='failed'", (time.time(), event_id)).rowcount:
            raise ValueError('Failed automation not found.')


def process_one():
    import assistant
    with closing(cache.connect()) as db, db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN IMMEDIATE')
        setting = db.execute("SELECT value FROM app_settings WHERE key='alert_ai_enabled'").fetchone()
        if setting and setting[0] == '0':
            return
        row = db.execute('''SELECT j.*,e.product,e.threshold,e.message,e.triggered_at,a.hold_minutes,a.confirmation,a.rationale
            FROM alert_ai_jobs j JOIN alert_events e ON e.id=j.event_id JOIN price_alerts a ON a.id=e.alert_id
            WHERE j.status='pending' ORDER BY j.event_id LIMIT 1''').fetchone()
        if not row:
            return
        job = dict(row)
        db.execute("UPDATE alert_ai_jobs SET status='running',updated_at=? WHERE event_id=?", (time.time(), job['event_id']))

    conversation_id = job['conversation_id']
    prompt = (f"Automatic paper-trading request for alert event #{job['event_id']}. "
              f"{job['message']} Trigger time: {job['triggered_at']} UTC epoch. "
              f"Alert rationale: {job['rationale'] or 'none provided'}. "
              f"Research the current {job['product']} market and inspect the paper wallet. "
              "The user authorizes you to choose a fairly high-risk, evidence-based simulated buy "
              "and place one paper order for this alerted market. Choose the entry, size, maximum spend, "
              "stop-loss, take-profit and maximum holding time in minutes based on available funds, market conditions and Kraken rules. "
              "Use the paper tools, record your strategy and rationale, and explain the result and risks. "
              "If the data or wallet cannot support a valid order, explain why instead of inventing inputs.")
    try:
        try:
            messages = conversations.load(conversation_id)
        except LookupError:
            conversations.save_message(conversation_id, 'user', prompt)
            messages = [{'role': 'user', 'content': prompt}]
        model = view_settings.get_model()
        if not model:
            raise RuntimeError('Select a model in the assistant chat before using alert automation.')
        allowed = {'get_paper_wallet', 'get_market_price', 'get_market_history', 'screen_kraken_markets',
                   'list_stored_market_data', 'query_stored_market_data', 'query_paper_history'}

        def run_tool(name, args):
            if name in allowed:
                return assistant.run_tool(name, args)
            if name != 'place_paper_order':
                return {'error': 'This automatic workflow only permits research and a single paper buy.'}
            if not isinstance(args, dict) or args.get('product', '').upper() != job['product']:
                return {'error': 'The paper order must use the alerted market.'}
            if not args.get('stop_loss') or not args.get('take_profit') or not args.get('rationale') or args.get('max_hold_minutes') is None:
                return {'error': 'Provide a stop-loss, take-profit, maximum holding time and rationale for the paper order.'}
            try:
                accepted = {'product', 'quantity', 'entry_type', 'entry_price', 'budget', 'stop_loss', 'take_profit', 'strategy', 'rationale', 'max_hold_minutes'}
                if set(args) != accepted:
                    raise ValueError('Provide all paper order fields.')
                return paper.place(**args, alert_event_id=job['event_id'])
            except (ValueError, TypeError) as error:
                return {'error': str(error)}

        reply = assistant.chat(messages, model=model, tool_runner=run_tool)
        conversations.save_message(conversation_id, 'assistant', reply, model)
        with closing(cache.connect()) as db, db:
            order = db.execute('SELECT id FROM paper_orders WHERE alert_event_id=?', (job['event_id'],)).fetchone()
            db.execute('''UPDATE alert_ai_jobs SET status=?,order_id=?,model=?,error=?,updated_at=? WHERE event_id=?''',
                       ('completed' if order else 'no_order', order[0] if order else None, model,
                        None if order else 'The assistant did not place an order. Open the conversation for details.', time.time(), job['event_id']))
    except Exception:
        logging.exception('Alert assistant workflow failed for event %s', job['event_id'])
        with closing(cache.connect()) as db, db:
            order = db.execute('SELECT id FROM paper_orders WHERE alert_event_id=?', (job['event_id'],)).fetchone()
            db.execute('''UPDATE alert_ai_jobs SET status=?,order_id=?,error=?,updated_at=? WHERE event_id=?''',
                       ('completed' if order else 'failed', order[0] if order else None,
                        'Order placed; assistant response was interrupted.' if order else 'Assistant could not complete this request. Check the selected model and connection, then retry.', time.time(), job['event_id']))


def start_worker():
    global _worker
    with _lock:
        if _worker is not None:
            return
        with closing(cache.connect()) as db, db:
            db.execute("UPDATE alert_ai_jobs SET status='pending' WHERE status='running'")
        def work():
            while True:
                try:
                    process_one()
                except Exception:
                    logging.exception('Alert assistant queue failed.')
                time.sleep(5)
        _worker = threading.Thread(target=work, name='alert-assistant', daemon=True)
        _worker.start()
