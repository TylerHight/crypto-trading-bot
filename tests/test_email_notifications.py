import json
import smtplib
import tempfile
import unittest
from decimal import Decimal
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import alerts
import cache
import email_notifications as emailer
import paper


class EmailNotificationTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.database = patch.object(cache, 'DB_PATH', Path(self.folder.name) / 'test.sqlite3')
        self.database.start()
        self.pair = patch('alerts.kraken._pair', return_value=('BTC-USD', {'key': 'XXBTZUSD', 'tick_size': '0.1', 'lot_decimals': 8, 'ordermin': '0.00006', 'costmin': '0.5'}))
        self.pair.start()
        self.keyring = patch('email_notifications.keyring.set_password')
        self.keyring.start()

    def tearDown(self):
        self.keyring.stop(); self.pair.stop(); self.database.stop(); self.folder.cleanup()

    def trigger(self):
        alert_id = alerts.create('BTC-USD', '100', 1, 'none', 'test')
        current = alerts.snapshot()['alerts'][0]
        alerts._update(current, {'state': 'triggered'}, 500)
        alerts._update(current, {'state': 'triggered'}, 501)
        return alert_id

    def test_trigger_creates_one_queued_email_and_delivers(self):
        emailer.save('sender@gmail.com', 'recipient@example.com', 'abcd efgh ijkl mnop')
        self.trigger()
        with patch('email_notifications._send') as send:
            emailer.deliver_pending(now=500)
            emailer.deliver_pending(now=501)
        send.assert_called_once()
        self.assertEqual(send.call_args.args[:2], ('sender@gmail.com', 'recipient@example.com'))
        self.assertEqual(emailer.status()['deliveries'][0]['status'], 'sent')
        with closing(cache.connect()) as db:
            config = db.execute('SELECT value FROM app_settings WHERE key=?', (emailer.SETTINGS_KEY,)).fetchone()[0]
        self.assertNotIn('abcd', config)

    def test_delivery_failure_retries_and_can_be_requeued(self):
        emailer.save('sender@gmail.com', 'recipient@example.com', 'secret')
        self.trigger()
        with patch('email_notifications._send', side_effect=smtplib.SMTPException('secret server error')):
            for now in (500, 560, 680, 920, 1400):
                emailer.deliver_pending(now)
        row = emailer.status()['deliveries'][0]
        self.assertEqual((row['status'], row['attempts']), ('failed', 5))
        self.assertNotIn('secret', json.dumps(row))
        with patch('email_notifications.time.time', return_value=2000):
            emailer.retry_failed()
        with patch('email_notifications._send') as send:
            emailer.deliver_pending(2000)
        send.assert_called_once()
        self.assertEqual(emailer.status()['deliveries'][0]['status'], 'sent')

    def test_disabled_alerts_not_queued_and_pending_is_paused(self):
        self.trigger()
        self.assertEqual(emailer.status()['deliveries'], [])
        emailer.save('sender@gmail.com', 'recipient@example.com', 'secret')
        with closing(cache.connect()) as db, db:
            event = db.execute('SELECT id FROM alert_events').fetchone()[0]
            emailer.enqueue(db, event, 500)
        emailer.disable()
        with patch('email_notifications._send') as send:
            emailer.deliver_pending(500)
        send.assert_not_called()
        self.assertEqual(emailer.status()['deliveries'][0]['status'], 'pending')

    def test_smtp_authentication_and_explicit_test(self):
        emailer.save('sender@gmail.com', 'recipient@example.com', 'secret')
        with patch('email_notifications.keyring.get_password', return_value='secret'), patch('email_notifications.smtplib.SMTP_SSL') as smtp:
            self.assertTrue(emailer.send_test()['sent'])
        client = smtp.return_value.__enter__.return_value
        client.login.assert_called_once_with('sender@gmail.com', 'secret')
        self.assertEqual(client.send_message.call_args.args[0]['To'], 'recipient@example.com')
        self.assertIn('portfolio value', client.send_message.call_args.args[0].get_content().lower())

    def test_order_and_each_fill_are_queued_with_portfolio(self):
        emailer.save('sender@gmail.com', 'recipient@example.com', 'secret')
        self.trigger()
        with patch('paper.time.time', return_value=510):
            paper.place('BTC-USD', '0.01', 'limit', '100', stop_loss='90', take_profit='110',
                        strategy='test', rationale='test trade', alert_event_id=1, max_hold_minutes=30)
        with patch('paper.time.time', return_value=521):
            paper.evaluate('BTC-USD', 520, Decimal('100'), [('100', '1')], [('99', '1')])
        with patch('paper.time.time', return_value=531):
            paper.evaluate('BTC-USD', 530, Decimal('111'), [('112', '1')], [('111', '1')])
        with patch('email_notifications._send') as send:
            emailer.deliver_pending(now=540)
        calls = send.call_args_list
        self.assertEqual(len(calls), 4)
        subjects = [call.args[2] for call in calls]
        self.assertTrue(any('paper order' in s for s in subjects))
        self.assertTrue(any('paper buy fill' in s for s in subjects))
        self.assertTrue(any('paper sell fill' in s for s in subjects))
        for call in calls:
            self.assertIn('portfolio value', call.args[3].lower())
        self.assertEqual({row['kind'] for row in emailer.status()['deliveries']}, {'alert', 'order', 'fill'})

    def test_stale_position_reports_unavailable_portfolio(self):
        with patch('paper.snapshot', return_value={'estimated_equity_usd': None, 'cash_usd': '5'}):
            text = emailer._portfolio_text()
        self.assertIn('unavailable', text)
        self.assertIn('Cash: 5 USD', text)


if __name__ == '__main__':
    unittest.main()
