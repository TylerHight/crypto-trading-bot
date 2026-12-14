"""Check a Coinbase Advanced Trade public product without credentials."""

import argparse
import json
import re
import sys
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from urllib.parse import urlencode


def validate_product(product):
    product = product.upper()
    if not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+", product):
        raise ValueError("Product must be a pair such as BTC-USD")
    return product


def get_product(product):
    """Fetch a public Coinbase product, validating the path component first."""
    product = validate_product(product)
    url = f"https://api.coinbase.com/api/v3/brokerage/market/products/{product}"
    request = Request(url, headers={"Accept": "application/json", "Cache-Control": "no-cache"})
    with urlopen(request, timeout=10) as response:
        data = json.load(response)
    for field in ("product_id", "price", "quote_currency_id"):
        if field not in data:
            raise ValueError(f"Coinbase response is missing {field}")
    return data


def get_candles(product, start, end, granularity):
    product = validate_product(product)
    params = urlencode({"start": start, "end": end, "granularity": granularity, "limit": 350})
    url = f"https://api.coinbase.com/api/v3/brokerage/market/products/{product}/candles?{params}"
    request = Request(url, headers={"Accept": "application/json", "Cache-Control": "no-cache"})
    with urlopen(request, timeout=10) as response:
        data = json.load(response)
    if not isinstance(data.get("candles"), list):
        raise ValueError("Coinbase response is missing candles")
    return data["candles"]


def main():
    parser = argparse.ArgumentParser(description="Get a Coinbase product's current price.")
    parser.add_argument("product", nargs="?", default="BTC-USD", help="Product ID, e.g. BTC-USD")
    args = parser.parse_args()
    product = args.product.upper()
    if not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+", product):
        parser.error("product must be a pair such as BTC-USD")

    try:
        data = get_product(product)
        print(f"{data['product_id']}: {data['price']} {data['quote_currency_id']}")
    except (HTTPError, URLError, TimeoutError, OSError, ValueError, KeyError) as error:
        print(f"Could not retrieve the product price: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
