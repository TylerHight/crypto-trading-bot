import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import alert_automation
import alerts
import cache
import conversations
import paper


class AlertAutomationTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(cache, 'DB_PATH', Path(folder) / 'test.sqlite3'))
        self.enterContext(patch('kraken._pair', return_value=('BTC-USD', {
            'tick_size': '0.1', 'lot_decimals': 8, 'ordermin': '0.00006', 'costmin': '0.5'})))
        self.enterContext(patch('view_settings.get_model', return_value='test-model'))

    def trigger(self):
        ident = alerts.create('BTC-USD', '100', 1, 'none', 'Test')
        alert = alerts.snapshot()['alerts'][0]
        alerts._update(alert, {'state': 'triggered'}, 2000)
        alerts._update(alert, {'state': 'triggered'}, 2001)
        return ident

    def test_trigger_creates_one_job_and_paper_order(self):
        self.trigger()
        def chat(messages, model, tool_runner):
            args = {'product': 'BTC-USD', 'quantity': '0.01', 'entry_type': 'limit', 'entry_price': '100',
                    'budget': None, 'stop_loss': '90', 'take_profit': '110', 'strategy': 'Breakout', 'rationale': 'Test', 'max_hold_minutes': 30}
            first = tool_runner('place_paper_order', args)
            second = tool_runner('place_paper_order', args)
            self.assertEqual(first['id'], second['id'])
            self.assertIn('error', tool_runner('cancel_price_monitor', {'id': 1}))
            return 'Paper order submitted.'
        with patch('assistant.chat', side_effect=chat):
            alert_automation.process_one()
            alert_automation.process_one()
        job = alert_automation.status()['jobs'][0]
        self.assertEqual(job['status'], 'completed')
        self.assertEqual(len(paper.snapshot()['orders']), 1)
        self.assertEqual(conversations.load(job['conversation_id'])[-1]['content'], 'Paper order submitted.')
        with closing(cache.connect()) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM alert_ai_jobs').fetchone()[0], 1)

    def test_failed_job_can_retry_and_pause_blocks_processing(self):
        self.trigger()
        with patch('assistant.chat', side_effect=RuntimeError('connection error')):
            alert_automation.process_one()
        job = alert_automation.status()['jobs'][0]
        self.assertEqual(job['status'], 'failed')
        alert_automation.retry(job['event_id'])
        alert_automation.set_enabled(False)
        with patch('assistant.chat') as chat:
            alert_automation.process_one()
        chat.assert_not_called()
        self.assertEqual(alert_automation.status()['jobs'][0]['status'], 'pending')

    def test_no_order_and_disabled_new_event(self):
        self.trigger()
        with patch('assistant.chat', return_value='Insufficient evidence to choose a valid order.'):
            alert_automation.process_one()
        self.assertEqual(alert_automation.status()['jobs'][0]['status'], 'no_order')
        alert_automation.set_enabled(False)
        self.trigger()
        self.assertEqual(len(alert_automation.status()['jobs']), 1)

    def test_interrupted_response_after_order_does_not_repeat_order(self):
        self.trigger()
        def interrupted(messages, model, tool_runner):
            args = {'product': 'BTC-USD', 'quantity': '0.01', 'entry_type': 'limit', 'entry_price': '100',
                    'budget': None, 'stop_loss': '90', 'take_profit': '110', 'strategy': None, 'rationale': 'Test', 'max_hold_minutes': 30}
            tool_runner('place_paper_order', args)
            raise RuntimeError('Stream interrupted')
        with patch('assistant.chat', side_effect=interrupted), self.assertLogs(level='ERROR'):
            alert_automation.process_one()
        job = alert_automation.status()['jobs'][0]
        self.assertEqual(job['status'], 'completed')
        self.assertIsNotNone(job['order_id'])
        self.assertEqual(len(paper.snapshot()['orders']), 1)
        with self.assertRaises(ValueError):
            alert_automation.retry(job['event_id'])


if __name__ == '__main__':
    unittest.main()
