"""Evaluate a price hold from closed Kraken one-minute candles.

This module does not schedule monitoring, create alerts, or send notifications.
"""
from decimal import Decimal, InvalidOperation


def evaluate_hold(candles, threshold, minutes, now):
    """Check whether every trade in the latest complete minute bars was above a level.

    `candles` are dictionaries with Unix-second `start`, decimal-string `low`, and
    integer `count` (number of trades). The current, incomplete minute is ignored.
    Missing or zero-trade bars cannot establish that a market held above the level.
    """
    try:
        level = Decimal(str(threshold))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError('Threshold must be a positive finite price') from None
    if not level.is_finite() or level <= 0 or type(minutes) is not int or not 1 <= minutes <= 720:
        raise ValueError('Invalid threshold or hold duration')
    if not isinstance(now, (int, float)) or isinstance(now, bool) or now < 0:
        raise ValueError('Invalid current time')
    last_closed = int(now) // 60 * 60 - 60
    expected = [last_closed - 60 * n for n in range(minutes - 1, -1, -1)]
    bars = {}
    for candle in candles:
        if not isinstance(candle, dict) or type(candle.get('start')) is not int:
            raise ValueError('Invalid candle timestamp')
        start = candle['start']
        if start % 60:
            raise ValueError('Candles must align to one-minute intervals')
        if start in bars:
            raise ValueError('Duplicate candle timestamp')
        bars[start] = candle
    missing = [start for start in expected if start not in bars]
    if missing:
        return {'status': 'insufficient_data', 'reason': 'missing_candles', 'missing_count': len(missing)}
    for start in expected:
        bar = bars[start]
        if type(bar.get('count')) is not int or bar['count'] < 0:
            raise ValueError('Invalid trade count')
        if bar['count'] == 0:
            return {'status': 'insufficient_data', 'reason': 'no_trades', 'start': start}
        try:
            low = Decimal(str(bar['low']))
        except (KeyError, InvalidOperation, TypeError, ValueError):
            raise ValueError('Invalid candle low') from None
        if not low.is_finite() or low <= 0:
            raise ValueError('Invalid candle low')
        if low <= level:
            return {'status': 'not_held', 'reason': 'threshold_touched_or_breached', 'start': start}
    return {'status': 'held', 'start': expected[0], 'end': last_closed + 60, 'minutes': minutes}
