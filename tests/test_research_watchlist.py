import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import assistant
import cache
import kraken
import watchlist


class ResearchTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.db = patch.object(cache, 'DB_PATH', Path(self.folder.name) / 'test.sqlite3')
        self.db.start()

    def tearDown(self):
        self.db.stop()
        self.folder.cleanup()

    def test_screen_scans_all_pairs_and_paginates(self):
        pairs = {'one': {'status': 'online', 'wsname': 'XBT/USD'}, 'two': {'status': 'online', 'wsname': 'ETH/EUR'}, 'off': {'status': 'cancel_only', 'wsname': 'OFF/USD'}}
        ticker = {'one': {'c': ['10'], 'o': '5', 'v': ['0', '3'], 't': [0, 4]}, 'two': {'c': ['2'], 'o': '2', 'v': ['0', '5'], 't': [0, 10]}}
        def fetch(name): return (pairs if name == 'AssetPairs' else ticker, 100, False)
        with patch('kraken._fetch', side_effect=fetch):
            page = kraken.screen('', '', 'trades', 0, 1)
            self.assertEqual(page['total_matching_pairs'], 2)
            self.assertEqual(page['markets'][0]['pair'], 'ETH/EUR')
            self.assertEqual(page['next_offset'], 1)
            self.assertEqual(kraken.screen('', 'USD', 'change', 0, 10)['markets'][0]['change_since_utc_open_pct'], '100.00')

    def test_watchlist_persists_and_symbol_matches_are_not_identity_claims(self):
        candidate = {'symbol': 'BTC', 'name': 'Bitcoin', 'thesis': 'Liquidity', 'risk': 'Volatility', 'sources': ['https://example.com/research']}
        pairs = [{'base': 'XBT', 'quote': 'USD', 'pair': 'XBT/USD'}]
        with patch('kraken.catalog', return_value=(pairs, 123, False)):
            result = watchlist.update_watchlist([candidate], 'A market screen')
        self.assertEqual(result['items'][0]['kraken_pairs'], ['XBT/USD'])
        self.assertEqual(watchlist.get_watchlist(), result)
        with self.assertRaises(ValueError):
            watchlist.update_watchlist([{**candidate, 'sources': ['javascript:alert(1)']}], 'method')
        self.assertEqual(watchlist.get_watchlist(), result)

    def test_search_citations_are_preserved(self):
        annotation = SimpleNamespace(type='url_citation', url='https://example.com/a', title='News')
        output = [SimpleNamespace(type='message', content=[SimpleNamespace(annotations=[annotation])])]
        self.assertEqual(assistant.citation_links(output), [('News', 'https://example.com/a')])

    def test_historical_chart_uses_saved_candles_and_rejects_missing_coverage(self):
        candles = [{'start': str(t), 'open': '10', 'high': '12', 'low': '9', 'close': '11', 'volume': '1'} for t in (0, 3600, 7200)]
        cache.put('kraken_history:BTC-USD:7d', {'product_id': 'BTC-USD', 'granularity': 'ONE_HOUR', 'candles': candles}, fetched_at=9000)
        with patch('kraken.time.time', return_value=20000):
            data = kraken.history_around('BTC-USD', '1h', 4000)
            self.assertEqual(data['granularity'], 'ONE_HOUR')
            self.assertEqual(len(data['candles']), 3)
            with self.assertRaisesRegex(ValueError, 'No saved price candles'):
                kraken.history_around('ETH-USD', '1h', 4000)


if __name__ == '__main__': unittest.main()
