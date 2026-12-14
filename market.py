"""Shared read-only market data services for the site and assistant."""
import time

import cache
from price import get_candles, get_product, validate_product

WINDOWS = {"1h": (3600, "ONE_MINUTE"), "24h": (86400, "FIVE_MINUTE"),
           "7d": (604800, "ONE_HOUR")}


def product_data(product):
    product = validate_product(product)
    key = f"product:{product}"
    cached = cache.get(key, 15)
    if cached:
        data, fetched_at = cached
    else:
        raw = get_product(product)
        fields = ("product_id", "price", "quote_currency_id", "base_currency_id",
                  "price_percentage_change_24h", "volume_24h")
        data = {field: raw.get(field) for field in fields}
        fetched_at = cache.put(key, data)
    return {**data, "fetched_at": fetched_at, "cached": bool(cached)}


def history_data(product, window):
    product = validate_product(product)
    if window not in WINDOWS:
        raise ValueError("Window must be 1h, 24h, or 7d")
    key = f"candles:{product}:{window}"
    cached = cache.get(key, 60)
    if cached:
        data, fetched_at = cached
    else:
        duration, granularity = WINDOWS[window]
        end = int(time.time())
        candles = get_candles(product, end - duration, end, granularity)
        data = {"product_id": product, "window": window, "granularity": granularity,
                "candles": sorted(candles, key=lambda candle: int(candle["start"]))}
        fetched_at = cache.put(key, data)
    return {**data, "fetched_at": fetched_at, "cached": bool(cached)}
