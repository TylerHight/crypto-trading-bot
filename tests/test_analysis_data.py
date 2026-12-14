import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import analysis_data
import assistant
import cache


class AnalysisDatabaseTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.path = Path(self.folder.name) / "market.sqlite3"
        self.path_patch = patch.object(cache, "DB_PATH", self.path)
        self.path_patch.start()

    def tearDown(self):
        self.path_patch.stop()
        self.folder.cleanup()

    def test_migration_idempotence_and_precision(self):
        quote = {"product_id": "BTC-USD", "price": "1.123456789123", "quote_currency_id": "USD"}
        candle = {"start": "100", "open": "1", "high": "2", "low": "1", "close": "1.123456789123", "volume": "3"}
        payload = {"product_id": "BTC-USD", "granularity": "ONE_MINUTE", "candles": [candle]}
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE market_cache (cache_key TEXT PRIMARY KEY, fetched_at REAL NOT NULL, payload TEXT NOT NULL)")
            db.execute("INSERT INTO market_cache VALUES (?, ?, ?)", ("product:BTC-USD", 200, json.dumps(quote)))
            db.execute("INSERT INTO market_cache VALUES (?, ?, ?)", ("candles:BTC-USD:1h", 200, json.dumps(payload)))
        cache.initialize()
        cache.initialize()
        data = analysis_data.query("candles", "BTC-USD", "ONE_MINUTE", None, None, 10)
        self.assertEqual(data["rows"][0]["close"], "1.123456789123")
        self.assertEqual(analysis_data.inventory()["snapshots"][0]["count"], 1)
        self.assertEqual(len(data["rows"]), 1)

    def test_new_observations_and_candle_updates(self):
        quote = {"product_id": "BTC-USD", "price": "10", "quote_currency_id": "USD"}
        cache.put("product:BTC-USD", quote)
        candle = {"start": "100", "open": "10", "high": "12", "low": "9", "close": "11", "volume": "2"}
        data = {"product_id": "BTC-USD", "granularity": "ONE_MINUTE", "candles": [candle]}
        cache.put("candles:BTC-USD:1h", data)
        candle["close"] = "12"
        cache.put("candles:BTC-USD:1h", data)
        result = analysis_data.query("candles", "BTC-USD", "ONE_MINUTE", 100, 101, 10)
        self.assertEqual(len(result["rows"]), 1)
        self.assertEqual(result["rows"][0]["close"], "12")
        self.assertEqual(len(analysis_data.query("snapshots", "BTC-USD", None, None, None, 10)["rows"]), 1)
        self.assertEqual(analysis_data.query("candles", "BTC-USD", "ONE_MINUTE", 101, None, 10)["rows"], [])

    def test_query_limits_and_tool_access(self):
        self.assertIn("candle_series", assistant.run_tool("list_stored_market_data", {}))
        for limit in (0, 201, True):
            with self.assertRaises(ValueError):
                analysis_data.query("snapshots", "BTC-USD", None, None, None, limit)
        with self.assertRaises(ValueError):
            analysis_data.query("candles", "BTC-USD", "ONE_MINUTE", 2**100, None, 10)
        with self.assertRaises(ValueError):
            analysis_data.query("snapshots", "BTC-USD' OR 1=1 --", None, None, None, 10)
        self.assertEqual(assistant.run_tool("unknown", {"product": "BTC-USD"}), {"error": "Unknown tool"})


if __name__ == "__main__":
    unittest.main()
