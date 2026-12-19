"""A local USD spot simulator using Kraken's public market data."""
import logging
import json
from bisect import bisect_right
import sqlite3
import threading
import time
from contextlib import closing
from decimal import Decimal, InvalidOperation, ROUND_UP

import cache
import kraken
import email_notifications
from price import validate_product

MAKER = Decimal('0.004')
TAKER = Decimal('0.008')
ZERO = Decimal(0)
CENT = Decimal('0.01')
MAX_ACTIVE = 20
CHART_EVENTS = 250
POLL_SECONDS = 10
ACTIVE = "('pending','entry_triggered','open')"
_worker = None
_worker_lock = threading.Lock()


def _number(value, label, optional=False):
    if optional and value is None:
        return None
    try:
        if not isinstance(value, (str, int)) or isinstance(value, bool) or len(str(value)) > 40:
            raise ValueError
        number = Decimal(value)
        if not number.is_finite() or number <= 0 or not -18 <= number.adjusted() <= 12:
            raise ValueError
    except (InvalidOperation, ValueError):
        raise ValueError(f'{label} must be a positive decimal.') from None
    return number


def _fee(gross, liquidity):
    return min(gross, (gross * (MAKER if liquidity == 'maker' else TAKER)).quantize(CENT, rounding=ROUND_UP))


def _fill_delta(side, gross, fee):
    return (Decimal(gross) if side == 'sell' else -Decimal(gross)) - Decimal(fee)


def _cash_and_fees(db):
    cash = _starting_cash(db) + sum((Decimal(row[0]) for row in db.execute(
        'SELECT amount FROM paper_cash_adjustments')), ZERO)
    fees = ZERO
    for side, gross, fee in db.execute('SELECT side,gross,fee FROM paper_fills'):
        cash += _fill_delta(side, gross, fee)
        fees += Decimal(fee)
    reserved = sum((Decimal(row[0]) for row in db.execute(
        "SELECT budget FROM paper_orders WHERE status IN ('pending','entry_triggered')")), ZERO)
    return cash, reserved, fees


def _starting_cash(db):
    return Decimal(db.execute("SELECT value FROM app_settings WHERE key='paper_start_cash'").fetchone()[0])


def set_cash(amount):
    try:
        target = Decimal(amount) if isinstance(amount, str) and len(amount) <= 40 else None
        if target is None or not target.is_finite() or not ZERO <= target <= Decimal('1000000000') or target != target.quantize(CENT):
            raise ValueError
    except (InvalidOperation, ValueError):
        raise ValueError('Enter a simulated USD balance from $0 to $1 billion, in cents.') from None
    with closing(cache.connect()) as db, db:
        db.execute('BEGIN IMMEDIATE')
        cash, reserved, _ = _cash_and_fees(db)
        if target < reserved:
            raise ValueError('Cash cannot be lower than the amount reserved for pending orders.')
        if target != cash:
            db.execute('''INSERT INTO paper_cash_adjustments (amount, recorded_at, after_fill_id)
                VALUES (?, ?, (SELECT coalesce(max(id), 0) FROM paper_fills))''',
                (str(target - cash), time.time()))
            _record_portfolio(db, time.time(), force=True)
    return {'cash_usd': str(target)}


def _cash_history(db, cash):
    # An adjustment follows the latest committed fill, even if their clocks tie.
    rows = db.execute('''SELECT f.id AS after_fill_id, 0 AS adjustment_id, f.filled_at AS recorded_at,
            f.side AS kind, o.product AS product, f.order_id AS order_id, f.gross AS amount, f.fee AS fee
        FROM paper_fills f JOIN paper_orders o ON o.id = f.order_id
        UNION ALL
        SELECT after_fill_id, id, recorded_at, 'adjustment', NULL, NULL, amount, NULL FROM paper_cash_adjustments
        ORDER BY after_fill_id DESC, adjustment_id DESC LIMIT ?''', (CHART_EVENTS + 1,)).fetchall()
    events = []
    for row in rows[:CHART_EVENTS]:
        kind = row['kind']
        delta = Decimal(row['amount']) if kind == 'adjustment' else _fill_delta(kind, row['amount'], row['fee'])
        events.append({'recorded_at': row['recorded_at'], 'kind': kind, 'product': row['product'],
                       'order_id': row['order_id'], 'delta_usd': str(delta), 'balance_usd': str(cash)})
        cash -= delta
    earlier = len(rows) > CHART_EVENTS
    baseline_time = rows[-1]['recorded_at'] if rows else None
    baseline = {'recorded_at': baseline_time, 'kind': 'prior_balance' if earlier else 'starting_balance',
                'balance_usd': str(cash)}
    return {'points': [baseline, *reversed(events)], 'has_earlier_events': earlier}


def place(product, quantity, entry_type, entry_price, budget=None, stop_loss=None, take_profit=None, strategy=None, rationale=None, alert_event_id=None, max_hold_minutes=None):
    if max_hold_minutes is not None and (type(max_hold_minutes) is not int or not 1 <= max_hold_minutes <= 525600):
        raise ValueError('Maximum holding time must be a whole number of minutes between 1 and 525600.')
    for value, label, limit in ((strategy, 'Strategy', 120), (rationale, 'Rationale', 2000)):
        if value is not None and (not isinstance(value, str) or len(value) > limit):
            raise ValueError(f'{label} must be text of at most {limit} characters.')
    if not isinstance(product, str):
        raise ValueError('Enter a Kraken USD pair, such as BTC-USD.')
    product = validate_product(product.strip())
    base, quote = product.split('-')
    base = {'XBT': 'BTC', 'XDG': 'DOGE'}.get(base, base)
    product = f'{base}-{quote}'
    if quote != 'USD':
        raise ValueError('The practice wallet supports Kraken USD spot pairs.')
    if entry_type not in ('limit', 'stop_market'):
        raise ValueError('Select Buy limit or Buy stop-market.')
    quantity = _number(quantity, 'Quantity')
    entry_price = _number(entry_price, 'Entry price')
    stop_loss = _number(stop_loss, 'Stop-loss', optional=True)
    take_profit = _number(take_profit, 'Take-profit', optional=True)
    if (stop_loss is not None and stop_loss >= entry_price) or (take_profit is not None and take_profit <= entry_price):
        raise ValueError('For a buy bracket, stop-loss must be below entry and take-profit above entry.')
    minimum_cost = quantity * entry_price + _fee(quantity * entry_price, 'taker')
    if entry_type == 'limit':
        budget = minimum_cost.quantize(CENT, rounding=ROUND_UP)
    else:
        budget = _number(budget, 'Maximum spend including fees')
        if budget != budget.quantize(CENT) or budget < minimum_cost:
            raise ValueError('Maximum spend must be in USD cents and cover the trigger price plus the taker fee.')
    _, pair = kraken._pair(product)
    lot = Decimal(1).scaleb(-int(pair['lot_decimals']))
    tick = Decimal(pair['tick_size'])
    if quantity % lot or quantity < Decimal(pair['ordermin']):
        raise ValueError(f"Use quantity increments of {lot} and at least {pair['ordermin']}.")
    if any(level is not None and level % tick for level in (entry_price, stop_loss, take_profit)):
        raise ValueError(f'Use price increments of {tick} for this market.')
    if quantity * entry_price < Decimal(pair.get('costmin') or '0'):
        raise ValueError(f"Order value must be at least ${pair['costmin']}.")
    now = time.time()
    with closing(cache.connect()) as db, db:
        db.execute('BEGIN IMMEDIATE')
        if alert_event_id is not None:
            existing = db.execute('SELECT id,product,status,budget FROM paper_orders WHERE alert_event_id=?', (alert_event_id,)).fetchone()
            if existing:
                return {'id': existing[0], 'product': existing[1], 'status': existing[2], 'reserved_usd': existing[3], 'existing': True}
        cash, reserved, _ = _cash_and_fees(db)
        if budget > cash - reserved:
            raise ValueError('Insufficient available practice USD, including fees.')
        if db.execute(f'SELECT count(*) FROM paper_orders WHERE status IN {ACTIVE}').fetchone()[0] >= MAX_ACTIVE:
            raise ValueError(f'The practice wallet supports up to {MAX_ACTIVE} live orders and positions.')
        cursor = db.execute('''INSERT INTO paper_orders
            (product,quantity,entry_type,entry_price,budget,stop_loss,take_profit,status,created_at,updated_at,strategy,rationale,alert_event_id,max_hold_minutes)
            VALUES (?,?,?,?,?,?,?,'pending',?,?,?,?,?,?)''', (product, str(quantity), entry_type, str(entry_price),
            str(budget), str(stop_loss) if stop_loss is not None else None,
            str(take_profit) if take_profit is not None else None, now, now,
            strategy.strip() if strategy else None, rationale.strip() if rationale else None, alert_event_id, max_hold_minutes))
        if alert_event_id is not None:
            email_notifications.enqueue_paper(db, 'order', cursor.lastrowid, now)
        return {'id': cursor.lastrowid, 'product': product, 'status': 'pending', 'reserved_usd': str(budget)}


def manage(order_id, action):
    if type(order_id) is not int or not 1 <= order_id < 2**63:
        raise ValueError('Use a valid paper order ID.')
    with closing(cache.connect()) as db, db:
        now = time.time()
        if action == 'cancel':
            changed = db.execute("""UPDATE paper_orders SET status='cancelled',updated_at=?,detail=NULL
                WHERE id=? AND status IN ('pending','entry_triggered')""", (now, order_id)).rowcount
            status = 'cancelled'
        elif action == 'close':
            changed = db.execute("""UPDATE paper_orders SET exit_reason='manual_close',updated_at=?,detail=NULL
                WHERE id=? AND status='open' AND exit_reason IS NULL""", (now, order_id)).rowcount
            status = 'close_requested'
        else:
            raise ValueError('Unsupported paper order action.')
        if not changed:
            raise ValueError('No eligible paper order or position with that ID.')
    return {'id': order_id, 'status': status}


def _walk_book(levels, quantity, limit=None):
    """Return cost and remaining depth for a complete fill, if available."""
    remaining, gross = quantity, ZERO
    available = []
    for price, size in levels:
        if not remaining or (limit is not None and price > limit):
            available.append((price, size))
            continue
        used = min(remaining, size)
        gross += used * price
        remaining -= used
        if size > used:
            available.append((price, size - used))
    return None if remaining else (gross, available)


def _record_fill(db, order, side, gross, liquidity, reason, now, observed, last, asks, bids):
    quantity = Decimal(order['quantity'])
    cursor = db.execute('''INSERT INTO paper_fills (order_id,side,quantity,price,gross,fee,liquidity,reason,filled_at)
        VALUES (?,?,?,?,?,?,?,?,?)''', (order['id'], side, str(quantity), str(gross / quantity), str(gross),
        str(_fee(gross, liquidity)), liquidity, reason, now))
    encode = lambda levels: json.dumps([[str(price), str(size)] for price, size in levels])
    db.execute('''INSERT INTO paper_fill_context(fill_id,observed_at,last_price,asks,bids,fee_rate,source)
        VALUES (?,?,?,?,?,?,?)''', (cursor.lastrowid, observed, str(last), encode(asks), encode(bids),
        str(MAKER if liquidity == 'maker' else TAKER), 'Kraken public ticker and order book'))
    email_notifications.enqueue_paper(db, 'fill', cursor.lastrowid, now)


def _record_portfolio(db, now, force=False):
    positions = db.execute("""SELECT o.quantity, m.bid, m.observed_at FROM paper_orders o
        LEFT JOIN paper_marks m ON m.product=o.product WHERE o.status='open'""").fetchall()
    if any(row[1] is None or not 0 <= now - row[2] <= 45 for row in positions):
        return
    previous = db.execute('SELECT recorded_at FROM paper_portfolio_values ORDER BY id DESC LIMIT 1').fetchone()
    interval = 60 if positions else 300
    if not force and previous and 0 <= now - previous[0] < interval:
        return
    cash, _, _ = _cash_and_fees(db)
    assets = ZERO
    for quantity, bid, _ in positions:
        gross = Decimal(quantity) * Decimal(bid)
        assets += gross - _fee(gross, 'taker')
    db.execute('INSERT INTO paper_portfolio_values(recorded_at,cash_usd,assets_usd,total_usd) VALUES (?,?,?,?)',
               (now, str(cash), str(assets), str(cash + assets)))


def evaluate(product, observed, last, asks, bids):
    asks = sorted((Decimal(level[0]), Decimal(level[1])) for level in asks)
    bids = sorted(((Decimal(level[0]), Decimal(level[1])) for level in bids), reverse=True)
    if not asks or not bids or not all(price.is_finite() and size.is_finite() and price > 0 and size > 0
                                       for price, size in asks + bids) or not last.is_finite() or last <= 0:
        raise ValueError('Invalid Kraken market snapshot.')
    now = time.time()
    if not 0 <= now - observed <= 20:
        return
    with closing(cache.connect()) as db, db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN IMMEDIATE')
        db.execute('''INSERT INTO paper_marks VALUES (?,?,?) ON CONFLICT(product) DO UPDATE
            SET bid=excluded.bid, observed_at=excluded.observed_at WHERE excluded.observed_at > paper_marks.observed_at''',
            (product, str(bids[0][0]), observed))
        orders = db.execute(f'SELECT * FROM paper_orders WHERE product=? AND status IN {ACTIVE} AND updated_at<=? ORDER BY id',
                            (product, observed)).fetchall()
        changed = False
        for order in orders:
            quantity = Decimal(order['quantity'])
            order_id = order['id']
            if order['status'] == 'open':
                reason = order['exit_reason']
                if not reason and order['stop_loss'] and last <= Decimal(order['stop_loss']):
                    reason = 'stop_loss'
                if not reason and order['take_profit'] and last >= Decimal(order['take_profit']):
                    reason = 'take_profit'
                if not reason:
                    continue
                fill = _walk_book(bids, quantity)
                if fill is None:
                    db.execute("UPDATE paper_orders SET exit_reason=?,detail=?,updated_at=? WHERE id=?",
                               (reason, 'Exit triggered. Waiting for sufficient displayed depth.', now, order_id))
                    continue
                gross, remaining_bids = fill
                _record_fill(db, order, 'sell', gross, 'taker', reason, now, observed, last, asks, bids)
                changed = True
                bids = remaining_bids
                db.execute("UPDATE paper_orders SET status='closed',exit_reason=?,detail=NULL,updated_at=? WHERE id=?",
                           (reason, now, order_id))
                continue
            entry = Decimal(order['entry_price'])
            is_limit = order['entry_type'] == 'limit'
            if not is_limit and order['status'] == 'pending' and last < entry:
                continue
            if is_limit and asks and asks[0][0] > entry:
                db.execute('UPDATE paper_orders SET resting=1,detail=NULL,updated_at=? WHERE id=?', (now, order_id))
                continue
            fill = _walk_book(asks, quantity, entry if is_limit else None)
            if fill is None:
                status = 'pending' if is_limit else 'entry_triggered'
                db.execute('UPDATE paper_orders SET status=?,detail=?,updated_at=? WHERE id=?',
                           (status, 'Waiting for sufficient displayed depth for a full fill.', now, order_id))
                continue
            gross, remaining_asks = fill
            liquidity = 'maker' if is_limit and order['resting'] else 'taker'
            if gross + _fee(gross, liquidity) > Decimal(order['budget']):
                db.execute("UPDATE paper_orders SET status='rejected',detail=?,updated_at=? WHERE id=?",
                           ('Fill would exceed maximum spend including fees.', now, order_id))
                continue
            _record_fill(db, order, 'buy', gross, liquidity, order['entry_type'], now, observed, last, asks, bids)
            changed = True
            asks = remaining_asks
            exit_at = now + order['max_hold_minutes'] * 60 if order['max_hold_minutes'] is not None else None
            db.execute("UPDATE paper_orders SET status='open',detail=NULL,updated_at=?,exit_at=? WHERE id=?", (now, exit_at, order_id))
        _record_portfolio(db, now, force=changed)


def snapshot(include_cash_history=False):
    with closing(cache.connect()) as db, db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        cash, reserved, fees = _cash_and_fees(db)
        starting_cash = _starting_cash(db)
        cash_history = _cash_history(db, cash) if include_cash_history else None
        active = [dict(row) for row in db.execute(f'SELECT * FROM paper_orders WHERE status IN {ACTIVE} ORDER BY id DESC')]
        recent = [dict(row) for row in db.execute(f'SELECT * FROM paper_orders WHERE status NOT IN {ACTIVE} ORDER BY id DESC LIMIT 25')]
        orders_by_id = {order['id']: order for order in active + recent}
        if orders_by_id:
            placeholders = ','.join('?' for _ in orders_by_id)
            for fill in db.execute(f'SELECT order_id,side,filled_at,price FROM paper_fills WHERE order_id IN ({placeholders})', tuple(orders_by_id)):
                prefix = 'entry' if fill['side'] == 'buy' else 'exit'
                orders_by_id[fill['order_id']][f'{prefix}_fill_at'] = fill['filled_at']
                orders_by_id[fill['order_id']][f'{prefix}_fill_price'] = fill['price']
        fills = [dict(row) for row in db.execute('SELECT f.*,o.product FROM paper_fills f JOIN paper_orders o ON o.id=f.order_id ORDER BY f.id DESC LIMIT 50')]
        marks = {row['product']: dict(row) for row in db.execute('SELECT * FROM paper_marks')}
        portfolio_history = [dict(row) for row in db.execute('SELECT recorded_at,cash_usd,assets_usd,total_usd FROM paper_portfolio_values ORDER BY id DESC LIMIT 2001')] if include_cash_history else []
        cash_continuity = False
        if include_cash_history and portfolio_history:
            portfolio_history.reverse()
            events = sorted(row[0] for row in db.execute('''SELECT filled_at FROM paper_fills WHERE filled_at>=?
                UNION ALL SELECT recorded_at FROM paper_cash_adjustments WHERE recorded_at>=?''',
                (portfolio_history[0]['recorded_at'], portfolio_history[0]['recorded_at'])))
            def unchanged_cash(before, after):
                if (Decimal(before['assets_usd']) != 0 or Decimal(after['assets_usd']) != 0 or
                        Decimal(before['cash_usd']) != Decimal(after['cash_usd']) or after['recorded_at'] < before['recorded_at']):
                    return False
                index = bisect_right(events, before['recorded_at'])
                return index == len(events) or events[index] > after['recorded_at']
            for previous, current in zip(portfolio_history, portfolio_history[1:]):
                current['cash_continuity'] = unchanged_cash(previous, current)
            last = portfolio_history[-1]
            now = time.time()
            cash_continuity = not any(row['status'] == 'open' for row in active) and unchanged_cash(last, {
                'assets_usd': '0', 'cash_usd': str(cash), 'recorded_at': now})
            portfolio_history.reverse()
        buy_costs, realized = {}, ZERO
        for order_id, side, gross, fee in db.execute('SELECT order_id,side,gross,fee FROM paper_fills ORDER BY id'):
            if side == 'buy':
                buy_costs[order_id] = Decimal(gross) + Decimal(fee)
            else:
                realized += Decimal(gross) - Decimal(fee) - buy_costs.pop(order_id)
    positions, estimated_value = [], ZERO
    for order in active:
        if order['status'] != 'open':
            continue
        mark = marks.get(order['product'])
        cost = buy_costs[order['id']]
        gross = Decimal(order['quantity']) * Decimal(mark['bid']) if mark else None
        value = gross - _fee(gross, 'taker') if gross is not None else None
        if value is not None:
            estimated_value += value
        positions.append({**order, 'cost_basis': str(cost), 'mark': mark,
                          'estimated_pnl': str(value - cost) if value is not None else None})
    fresh = all(position['mark'] and 0 <= time.time() - position['mark']['observed_at'] <= 45 for position in positions)
    return {'starting_usd': str(starting_cash), 'cash_usd': str(cash), 'reserved_usd': str(reserved),
            'available_usd': str(cash - reserved), 'fees_usd': str(fees), 'realized_pnl_usd': str(realized),
            'estimated_equity_usd': str(estimated_value + cash) if fresh else None,
            'maker_rate': str(MAKER), 'taker_rate': str(TAKER), 'positions': positions,
            'orders': [row for row in active if row['status'] != 'open'], 'recent_orders': recent, 'fills': fills,
            **({'cash_history': cash_history, 'portfolio_history': {'points': list(reversed(portfolio_history[:2000])), 'has_earlier_events': len(portfolio_history) > 2000, 'cash_continuity_to_now': cash_continuity}} if include_cash_history else {})}


def query_history(kind, order_id=None, limit=20, offset=0):
    if kind not in ('orders', 'fills', 'events') or type(limit) is not int or not 1 <= limit <= 25 or type(offset) is not int or not 0 <= offset <= 100000:
        raise ValueError('Invalid paper history page or type.')
    if order_id is not None and (type(order_id) is not int or not 1 <= order_id < 2**63):
        raise ValueError('Invalid paper order ID.')
    queries = {
        'orders': ('SELECT o.* FROM paper_orders o', 'o.id', 'o.id'),
        'fills': ('''SELECT f.*, o.product, c.observed_at, c.last_price, c.asks, c.bids, c.fee_rate, c.source
                    FROM paper_fills f JOIN paper_orders o ON o.id=f.order_id
                    LEFT JOIN paper_fill_context c ON c.fill_id=f.id''', 'f.order_id', 'f.id'),
        'events': ('SELECT e.*, o.product FROM paper_order_events e JOIN paper_orders o ON o.id=e.order_id', 'e.order_id', 'e.id'),
    }
    query, filter_column, sort_column = queries[kind]
    params = []
    if order_id is not None:
        query += f' WHERE {filter_column}=?'
        params.append(order_id)
    query += f' ORDER BY {sort_column} DESC LIMIT ? OFFSET ?'
    with closing(cache.connect()) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(query, (*params, limit + 1, offset)).fetchall()
    items = [dict(row) for row in rows[:limit]]
    if kind == 'fills':
        for item in items:
            for field in ('asks', 'bids'):
                if item[field] is not None:
                    item[field] = json.loads(item[field])
    return {'kind': kind, 'items': items, 'next_offset': offset + limit if len(rows) > limit else None,
            'note': 'Times are Unix seconds UTC. Baseline events capture existing state at migration. Older fills may lack market context.'}


def poll_once():
    with closing(cache.connect()) as db, db:
        now = time.time()
        db.execute("""UPDATE paper_orders SET exit_reason='time_exit', updated_at=?,
            detail='Maximum holding time reached; waiting for market data and sufficient depth.'
            WHERE status='open' AND exit_reason IS NULL AND exit_at IS NOT NULL AND exit_at<=?""", (now, now))
    with closing(cache.connect()) as db:
        products = [row[0] for row in db.execute(f'SELECT DISTINCT product FROM paper_orders WHERE status IN {ACTIVE}')]
    for product in products:
        try:
            evaluate(product, *kraken.paper_market(product))
        except (OSError, ValueError, InvalidOperation, KeyError, IndexError):
            logging.warning('Paper orders for %s are waiting for valid Kraken data.', product)
    with closing(cache.connect()) as db, db:
        db.execute('BEGIN IMMEDIATE')
        _record_portfolio(db, time.time())


def start_worker():
    global _worker
    with _worker_lock:
        if _worker is not None:
            return

        def work():
            while True:
                try:
                    poll_once()
                except Exception:
                    logging.exception('Paper trading poll failed.')
                time.sleep(POLL_SECONDS)

        _worker = threading.Thread(target=work, name='paper-trading', daemon=True)
        _worker.start()
