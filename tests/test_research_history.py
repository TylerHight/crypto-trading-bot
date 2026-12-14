import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import alerts
import assistant
import cache
import research_history
import watchlist


class ResearchHistoryTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.path = Path(self.folder.name) / 'db.sqlite3'
        self.db_patch = patch.object(cache, 'DB_PATH', self.path)
        self.db_patch.start()
        self.pair = patch('alerts.kraken._pair', return_value=('BTC-USD', {'key': 'XXBTZUSD'}))
        self.pair.start()

    def tearDown(self):
        self.pair.stop()
        self.db_patch.stop()
        self.folder.cleanup()

    def test_watchlists_keep_ranked_research_and_query_pages(self):
        candidate = {'symbol': 'BTC', 'name': 'Bitcoin', 'thesis': 'First thesis', 'risk': 'Risk', 'sources': ['https://example.com/a']}
        with patch('watchlist.kraken.catalog', return_value=({}, 50, False)), patch('watchlist.kraken.symbol_matches', return_value=['XBT/USD']):
            with patch('watchlist.time.time', return_value=100):
                watchlist.update_watchlist([candidate], 'First method')
            with patch('watchlist.time.time', return_value=200):
                watchlist.update_watchlist([{**candidate, 'thesis': 'Second thesis'}], 'Second method')
        page = assistant.run_tool('query_watchlist_history', {'start': None, 'end': None, 'limit': 1, 'offset': 0})
        self.assertEqual(page['snapshots'][0]['methodology'], 'Second method')
        self.assertEqual(page['next_offset'], 1)
        prior = research_history.watchlists(end=200, limit=1)['snapshots'][0]
        self.assertEqual(prior['items'][0]['thesis'], 'First thesis')
        self.assertEqual(prior['items'][0]['sources'], ['https://example.com/a'])
        self.assertEqual(prior['items'][0]['kraken_pairs'], ['XBT/USD'])

    def test_alert_versions_and_trigger_are_recorded_once(self):
        with patch('alerts.time.time', return_value=100):
            ident = alerts.create('BTC-USD', '100', 15, 'none', 'Original')
        old = alerts.snapshot()['alerts'][0]
        with patch('alerts.time.time', return_value=200):
            alerts.edit(ident, 'BTC-USD', '120', 30, 'momentum', 'Revised')
        alerts._update(old, {'state': 'triggered'}, 250)
        current = alerts.snapshot()['alerts'][0]
        alerts._update(current, {'state': 'triggered'}, 300)
        alerts._update(current, {'state': 'triggered'}, 301)
        rows = assistant.run_tool('query_alert_history', {'alert_id': ident, 'product': 'BTC-USD', 'start': None, 'end': None, 'limit': 20, 'offset': 0})['changes']
        self.assertEqual([row['action'] for row in rows], ['triggered', 'edited', 'created'])
        self.assertEqual([(row['threshold'], row['hold_minutes'], row['rationale']) for row in rows], [('120', 30, 'Revised'), ('120', 30, 'Revised'), ('100', 15, 'Original')])
        with self.assertRaises(ValueError):
            alerts.cancel(ident)
        self.assertEqual(len(research_history.alert_changes(alert_id=ident)['changes']), 3)

    def test_migration_captures_only_available_baselines_once(self):
        cache.initialize()
        current = {'items': [{'symbol': 'SOL', 'name': 'Solana', 'thesis': 'Thesis', 'risk': 'Risk', 'sources': [], 'kraken_pairs': []}], 'methodology': 'Method', 'updated_at': 50, 'kraken_catalog_fetched_at': 40}
        with closing(cache.connect()) as db, db:
            db.execute("DELETE FROM schema_migrations WHERE name='research_alert_history_v1'")
            db.execute("INSERT INTO app_settings VALUES ('research_watchlist', ?)", (json.dumps(current),))
            db.execute("INSERT INTO price_alerts (product,threshold,hold_minutes,confirmation,rationale,status,created_at,updated_at,monitoring_since) VALUES ('BTC-USD','100',15,'none','','monitoring',1,2,2)")
        cache._initialized.discard(str(self.path.resolve()))
        with patch('cache.time.time', return_value=300):
            cache.initialize()
        baseline = research_history.watchlists()['snapshots'][0]
        self.assertEqual((baseline['origin'], baseline['updated_at'], baseline['recorded_at']), ('baseline', 50, 300))
        self.assertEqual(research_history.alert_changes()['changes'][0]['action'], 'baseline')
        cache._initialized.discard(str(self.path.resolve()))
        cache.initialize()
        self.assertEqual(len(research_history.watchlists()['snapshots']), 1)
        self.assertEqual(len(research_history.alert_changes()['changes']), 1)

    def test_cancel_history_and_invalid_filters(self):
        ident = alerts.create('BTC-USD', '100', 15, 'none', '')
        alerts.cancel(ident)
        self.assertEqual([row['action'] for row in research_history.alert_changes(alert_id=ident)['changes']], ['cancelled', 'created'])
        with self.assertRaises(ValueError):
            research_history.watchlists(limit=11)
        with self.assertRaises(ValueError):
            research_history.alert_changes(start=10, end=10)

    def test_assistant_can_cancel_only_active_alert(self):
        ident = alerts.create('BTC-USD', '100', 15, 'none', '')
        self.assertEqual(assistant.run_tool('cancel_price_monitor', {'id': ident})['cancelled'], True)
        self.assertEqual(alerts.snapshot()['alerts'][0]['status'], 'cancelled')
        self.assertIn('error', assistant.run_tool('cancel_price_monitor', {'id': ident}))
        self.assertEqual(research_history.alert_changes(alert_id=ident)['changes'][0]['action'], 'cancelled')

    def test_hide_triggered_preserves_history_and_trigger_event(self):
        ident = alerts.create('BTC-USD', '100', 15, 'none', '')
        with self.assertRaises(ValueError):
            alerts.hide_triggered(ident)
        current = alerts.snapshot()['alerts'][0]
        alerts._update(current, {'state': 'triggered'}, 2000)
        alerts.hide_triggered(ident)
        self.assertEqual(alerts.snapshot()['alerts'], [])
        self.assertEqual(alerts.snapshot()['events'][0]['hidden'], 1)
        self.assertEqual(research_history.alert_changes(alert_id=ident)['changes'][0]['action'], 'hidden')
        self.assertEqual(len(research_history.alert_changes(alert_id=ident, action='triggered')['changes']), 1)
        with self.assertRaises(ValueError):
            alerts.hide_triggered(ident)

    def test_history_write_failure_rolls_back_changes(self):
        with patch('cache.record_alert_revision', side_effect=RuntimeError('storage failed')):
            with self.assertRaises(RuntimeError):
                alerts.create('BTC-USD', '100', 15, 'none', '')
        self.assertEqual(alerts.snapshot()['alerts'], [])
        candidate = {'symbol': 'BTC', 'name': 'Bitcoin', 'thesis': 'Thesis', 'risk': 'Risk', 'sources': []}
        with patch('watchlist.kraken.catalog', return_value=({}, 50, False)), patch('watchlist.kraken.symbol_matches', return_value=[]), patch('cache.store_watchlist_snapshot', side_effect=RuntimeError('storage failed')):
            with self.assertRaises(RuntimeError):
                watchlist.update_watchlist([candidate], 'Method')
        self.assertIsNone(watchlist.get_watchlist())


if __name__ == '__main__':
    unittest.main()
