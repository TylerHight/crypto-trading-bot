import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import alerts
import cache


class AlertTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.db = patch.object(cache, 'DB_PATH', Path(self.folder.name) / 'db.sqlite3')
        self.db.start()
        self.pair = patch('alerts.kraken._pair', return_value=('BTC-USD', {'key': 'XXBTZUSD'}))
        self.pair.start()

    def tearDown(self):
        self.pair.stop()
        self.db.stop()
        self.folder.cleanup()

    def bars(self, end, count, low='101', volume='1'):
        return [{'start': end - (count - i) * 60, 'low': low, 'close': str(100 + i), 'count': 1, 'volume': volume} for i in range(count)]

    def test_confirmation_rules(self):
        bars = self.bars(6000, 75)
        for bar in bars[-15:]: bar['volume'] = '2'
        self.assertTrue(alerts.confirmation_met('volume', bars, 6001))
        self.assertTrue(alerts.confirmation_met('momentum', bars, 6001))
        self.assertTrue(alerts.confirmation_met('btc_recovery', bars, 6001, bars))
        self.assertTrue(alerts.confirmation_met('volume_momentum_btc_recovery', bars, 6001, bars))
        self.assertIsNone(alerts.confirmation_met('volume', bars[1:], 6001))
        bars[-1]['count'] = 0
        self.assertIsNone(alerts.confirmation_met('momentum', bars, 6001))

    def test_persistent_one_shot_edit_and_stale_worker(self):
        with patch('alerts.time.time', return_value=1000):
            ident = alerts.create('BTC-USD', '100', 15, 'none', 'Test')
        old = alerts.snapshot()['alerts'][0]
        self.assertEqual(alerts.evaluate(old, self.bars(1860, 15), 1861)['state'], 'monitoring')
        self.assertEqual(alerts.evaluate(old, self.bars(1980, 15), 1981)['state'], 'triggered')
        with patch('alerts.time.time', return_value=1100):
            alerts.edit(ident, 'BTC-USD', '200', 30, 'momentum', 'Edited')
        alerts._update(old, {'state': 'triggered', 'reason': 'confirmed'}, 2000)
        self.assertFalse(alerts.snapshot()['events'])
        current = alerts.snapshot()['alerts'][0]
        alerts._update(current, {'state': 'triggered', 'reason': 'confirmed'}, 2001)
        alerts._update(current, {'state': 'triggered', 'reason': 'confirmed'}, 2002)
        self.assertEqual(len(alerts.snapshot()['events']), 1)
        self.assertEqual(alerts.snapshot()['alerts'][0]['status'], 'triggered')

    def test_cancel_and_outage_prevent_trigger(self):
        ident = alerts.create('BTC-USD', '100', 15, 'none', '')
        with patch('alerts.fetch_candles', side_effect=OSError('offline')):
            alerts.poll_once()
        self.assertEqual(alerts.snapshot()['alerts'][0]['status'], 'data_unavailable')
        alerts.cancel(ident)
        self.assertEqual(alerts.snapshot()['alerts'][0]['status'], 'cancelled')

    def test_poll_fires_once_and_saves_event(self):
        with patch('alerts.time.time', return_value=1000):
            alerts.create('BTC-USD', '100', 15, 'none', '')
        with patch('alerts.fetch_candles', return_value=self.bars(1980, 15)), patch('alerts.time.time', return_value=1981):
            alerts.poll_once()
            alerts.poll_once()
        data = alerts.snapshot()
        self.assertEqual(data['alerts'][0]['status'], 'triggered')
        self.assertEqual(len(data['events']), 1)


if __name__ == '__main__': unittest.main()
