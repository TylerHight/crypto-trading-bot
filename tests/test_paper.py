import tempfile
import unittest
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import assistant
import cache
import paper


class PaperWalletTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(cache, 'DB_PATH', Path(folder) / 'paper.sqlite3'))
        self.enterContext(patch.object(cache, 'DEFAULT_PAPER_START', '10000'))
        self.enterContext(patch('kraken._pair', return_value=('BTC-USD', {
            'tick_size': '0.1', 'lot_decimals': 8, 'ordermin': '0.00006', 'costmin': '0.5',
        })))

    def sample(self, last, asks, bids, when):
        with patch('paper.time.time', return_value=when + 1):
            paper.evaluate('BTC-USD', when, Decimal(last), asks, bids)

    def place(self, **overrides):
        order = {'product': 'BTC-USD', 'quantity': '1', 'entry_type': 'limit',
                 'entry_price': '100', 'budget': None, 'stop_loss': '90', 'take_profit': '110'}
        with patch('paper.time.time', return_value=100):
            return assistant.run_tool('place_paper_order', {**order, **overrides})

    def test_resting_limit_and_oco_update_wallet_with_fees(self):
        order = self.place()
        self.assertEqual(order['reserved_usd'], '100.80')
        self.sample('101', [('101', '1')], [('100', '1')], 110)
        self.assertEqual(paper.snapshot()['fills'], [])
        self.sample('99', [('99', '.5'), ('100', '.5')], [('98', '1')], 120)
        wallet = paper.snapshot()
        self.assertEqual(wallet['fills'][0]['liquidity'], 'maker')
        self.assertEqual(wallet['positions'][0]['entry_fill_at'], 121)
        self.assertEqual(Decimal(wallet['positions'][0]['entry_fill_price']), Decimal('99.5'))
        self.assertNotIn('exit_fill_at', wallet['positions'][0])
        self.assertEqual(Decimal(wallet['positions'][0]['cost_basis']), Decimal('99.90'))
        self.assertEqual(wallet['reserved_usd'], '0')
        self.sample('111', [('111', '1')], [('109', '1')], 130)
        self.sample('89', [('89', '1')], [('88', '1')], 140)
        wallet = paper.snapshot()
        self.assertEqual([fill['reason'] for fill in wallet['fills']], ['take_profit', 'limit'])
        self.assertEqual(wallet['positions'], [])
        self.assertEqual(wallet['recent_orders'][0]['entry_fill_at'], 121)
        self.assertEqual(wallet['recent_orders'][0]['exit_fill_at'], 131)
        self.assertEqual(Decimal(wallet['recent_orders'][0]['exit_fill_price']), Decimal('109'))
        self.assertEqual(Decimal(wallet['realized_pnl_usd']), Decimal('8.22'))
        self.assertEqual(Decimal(wallet['fees_usd']), Decimal('1.28'))

    def test_stop_market_caps_spend_and_releases_reservation(self):
        self.place(entry_type='stop_market', budget='103')
        self.sample('99', [('99', '1')], [('98', '1')], 110)
        self.assertEqual(paper.snapshot()['orders'][0]['status'], 'pending')
        self.sample('104', [('104', '1')], [('103', '1')], 120)
        wallet = paper.snapshot()
        self.assertEqual(wallet['recent_orders'][0]['status'], 'rejected')
        self.assertEqual(wallet['available_usd'], '10000')
        self.assertEqual(wallet['fills'], [])

    def test_triggered_stop_loss_stays_armed_during_illiquidity(self):
        self.place()
        self.sample('99', [('100', '1')], [('99', '1')], 110)
        self.sample('85', [('85', '1')], [('84', '.5')], 120)
        self.assertEqual(paper.snapshot()['positions'][0]['exit_reason'], 'stop_loss')
        self.sample('95', [('96', '1')], [('95', '1')], 130)
        self.assertEqual(paper.snapshot()['fills'][0]['reason'], 'stop_loss')

    def test_time_exit_starts_at_fill_and_waits_for_market_after_expiry(self):
        self.place(max_hold_minutes=2)
        self.sample('101', [('101', '1')], [('100', '1')], 110)
        self.assertIsNone(paper.snapshot()['orders'][0]['exit_at'])
        self.sample('99', [('100', '1')], [('99', '1')], 120)
        self.assertEqual(paper.snapshot()['positions'][0]['exit_at'], 241)
        with patch('paper.time.time', return_value=242), patch('kraken.paper_market', side_effect=OSError('offline')):
            paper.poll_once()
        self.assertEqual(paper.snapshot()['positions'][0]['exit_reason'], 'time_exit')
        self.sample('99', [('100', '1')], [('98', '1')], 250)
        wallet = paper.snapshot()
        self.assertEqual(wallet['positions'], [])
        self.assertEqual(wallet['fills'][0]['reason'], 'time_exit')

    def test_invalid_holding_period_is_rejected(self):
        for value in (0, -1, True, '20', 525601):
            self.assertIn('error', self.place(max_hold_minutes=value))

    def test_cancel_releases_cash_and_stale_sample_does_not_fill(self):
        order = self.place()
        self.sample('99', [('99', '1')], [('98', '1')], 99)
        self.assertEqual(paper.snapshot()['fills'], [])
        cancel = assistant.run_tool('manage_paper_order', {'action': 'cancel', 'id': order['id']})
        self.assertEqual(cancel['status'], 'cancelled')
        self.assertEqual(paper.snapshot()['available_usd'], '10000')

    def test_cash_adjustments_keep_fee_adjusted_trade_history(self):
        with patch('paper.time.time', return_value=90):
            self.assertEqual(assistant.run_tool('set_paper_cash', {'amount': '500'})['cash_usd'], '500')
        self.place()
        with self.assertRaisesRegex(ValueError, 'reserved'):
            paper.set_cash('100')
        self.sample('99', [('99', '1')], [('98', '1')], 110)
        with patch('paper.time.time', return_value=115):
            paper.set_cash('750.00')
        self.sample('111', [('112', '1')], [('111', '1')], 120)
        wallet = paper.snapshot(include_cash_history=True)
        points = wallet['cash_history']['points']
        self.assertEqual([point['kind'] for point in points],
                         ['starting_balance', 'adjustment', 'buy', 'adjustment', 'sell'])
        self.assertEqual([Decimal(point['balance_usd']) for point in points],
                         list(map(Decimal, ['10000', '500', '400.20', '750', '860.11'])))
        self.assertEqual(points[-1]['balance_usd'], wallet['cash_usd'])
        self.assertEqual(Decimal(wallet['realized_pnl_usd']), Decimal('10.31'))

    def test_cash_history_keeps_opening_balance_when_limited(self):
        paper.set_cash('500')
        paper.set_cash('1200')
        paper.set_cash('1200.00')
        with patch('paper.CHART_EVENTS', 1):
            history = paper.snapshot(include_cash_history=True)['cash_history']
        self.assertTrue(history['has_earlier_events'])
        self.assertEqual([point['kind'] for point in history['points']], ['prior_balance', 'adjustment'])
        self.assertEqual([point['balance_usd'] for point in history['points']], ['500', '1200'])

    def test_new_wallet_starts_at_twenty(self):
        with patch.object(cache, 'DEFAULT_PAPER_START', '20'):
            wallet = paper.snapshot(include_cash_history=True)
        self.assertEqual(wallet['starting_usd'], '20')
        self.assertEqual(wallet['cash_usd'], '20')
        self.assertEqual(wallet['cash_history']['points'][0]['balance_usd'], '20')

    def test_existing_wallet_keeps_its_recorded_balance_during_upgrade(self):
        self.place()
        with closing(cache.connect()) as db, db:
            db.execute("DELETE FROM app_settings WHERE key='paper_start_cash'")
            db.execute("DELETE FROM schema_migrations WHERE name='paper_start_cash_v1'")
        cache._initialized.discard(str(Path(cache.DB_PATH).resolve()))
        with patch.object(cache, 'DEFAULT_PAPER_START', '20'):
            wallet = paper.snapshot()
        self.assertEqual(wallet['starting_usd'], '10000')
        self.assertEqual(wallet['available_usd'], '9899.20')

    def test_analytics_capture_context_and_state_changes(self):
        order = self.place(strategy='Breakout', rationale='Test entry')
        self.sample('101', [('101', '2')], [('100', '2')], 110)
        self.sample('99', [('99', '.5'), ('100', '.5')], [('98', '1')], 120)
        self.sample('111', [('112', '1')], [('109', '1')], 130)
        query = lambda kind: assistant.run_tool('query_paper_history', {'kind': kind, 'order_id': order['id'], 'limit': 25, 'offset': 0})['items']
        self.assertEqual(query('orders')[0]['rationale'], 'Test entry')
        self.assertEqual(query('orders')[0]['strategy'], 'Breakout')
        fills = query('fills')
        self.assertEqual(fills[1]['asks'], [['99', '0.5'], ['100', '0.5']])
        self.assertEqual(fills[1]['last_price'], '99')
        self.assertEqual(fills[1]['fee_rate'], '0.004')
        self.assertEqual(fills[0]['bids'], [['109', '1']])
        self.assertEqual([e['status'] for e in reversed(query('events'))], ['pending', 'pending', 'open', 'closed'])
        self.assertEqual(query('events')[2]['resting'], 1)

    def test_legacy_order_gets_baseline_without_inventing_fill_context(self):
        order = self.place()
        self.sample('99', [('99', '1')], [('98', '1')], 110)
        with closing(cache.connect()) as db, db:
            db.execute('DELETE FROM paper_fill_context')
            db.execute('DELETE FROM paper_order_events')
            db.execute("DELETE FROM schema_migrations WHERE name='paper_analytics_v1'")
        cache._initialized.discard(str(Path(cache.DB_PATH).resolve()))
        events = paper.query_history('events', order['id'])['items']
        self.assertEqual(events[0]['event'], 'baseline')
        self.assertIsNone(paper.query_history('fills', order['id'])['items'][0]['asks'])
        cache._initialized.discard(str(Path(cache.DB_PATH).resolve()))
        self.assertEqual(len(paper.query_history('events', order['id'])['items']), 1)

    def test_paper_history_pagination(self):
        for _ in range(3):
            self.place()
        first = paper.query_history('orders', limit=2)
        self.assertEqual(len(first['items']), 2)
        second = paper.query_history('orders', limit=2, offset=first['next_offset'])
        self.assertEqual(len(second['items']), 1)
        self.assertIsNone(second['next_offset'])
        with self.assertRaises(ValueError):
            paper.query_history('fills', limit=26)

    def test_portfolio_history_includes_cash_and_fresh_position_value(self):
        with patch('paper.time.time', return_value=90):
            paper.set_cash('500')
        self.place()
        self.sample('99', [('99', '1')], [('98', '1')], 110)
        with patch('paper.time.time', return_value=111):
            wallet = paper.snapshot(include_cash_history=True)
        first, bought = wallet['portfolio_history']['points']
        self.assertEqual((Decimal(first['cash_usd']), Decimal(first['assets_usd'])), (Decimal('500'), Decimal('0')))
        self.assertEqual(Decimal(bought['cash_usd']), Decimal('400.20'))
        self.assertEqual(Decimal(bought['assets_usd']), Decimal('97.21'))
        self.assertEqual(Decimal(bought['total_usd']), Decimal('497.41'))
        self.assertEqual(Decimal(wallet['estimated_equity_usd']), Decimal('497.41'))
        self.sample('111', [('112', '1')], [('111', '1')], 120)
        closed = paper.snapshot(include_cash_history=True)['portfolio_history']['points'][-1]
        self.assertEqual(Decimal(closed['assets_usd']), Decimal('0'))
        self.assertEqual(Decimal(closed['total_usd']), Decimal('510.31'))

    def test_idle_cash_samples_and_reconstructs_safe_gaps(self):
        with patch('paper.time.time', return_value=100):
            paper.poll_once()
        with patch('paper.time.time', return_value=500):
            paper.poll_once()
            history = paper.snapshot(include_cash_history=True)['portfolio_history']
        self.assertEqual(len(history['points']), 2)
        self.assertTrue(history['points'][1]['cash_continuity'])
        self.assertTrue(history['cash_continuity_to_now'])
        with closing(cache.connect()) as db, db:
            db.execute("INSERT INTO paper_cash_adjustments(amount,recorded_at,after_fill_id) VALUES ('-1',600,0),('1',601,0)")
            db.execute("INSERT INTO paper_portfolio_values(recorded_at,cash_usd,assets_usd,total_usd) VALUES (1000,'10000','0','10000')")
        with patch('paper.time.time', return_value=1000):
            history = paper.snapshot(include_cash_history=True)['portfolio_history']
        self.assertFalse(history['points'][-1]['cash_continuity'])


if __name__ == '__main__':
    unittest.main()
