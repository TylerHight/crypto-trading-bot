import json
import tempfile
import threading
import unittest
import uuid
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.request import Request, urlopen
from urllib.error import HTTPError

import cache
import conversations
import alerts
from app import Handler


class ConversationTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.path = patch.object(cache, 'DB_PATH', Path(self.folder.name) / 'test.sqlite3')
        self.path.start()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f'http://127.0.0.1:{self.server.server_port}'

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.path.stop()
        self.folder.cleanup()

    def post(self, path, data):
        req = Request(self.base + path, data=json.dumps(data).encode(), headers={'Content-Type': 'application/json', 'Origin': self.base})
        with urlopen(req, timeout=5) as response:
            return json.load(response)

    def test_turns_persist_and_can_be_reopened(self):
        first, second = str(uuid.uuid4()), str(uuid.uuid4())
        with patch('assistant.chat', return_value='First answer'):
            self.post('/api/chat', {'conversation_id': first, 'model': 'model-a', 'messages': [{'role': 'user', 'content': 'First question'}]})
        with patch('assistant.chat', return_value='Another answer'):
            self.post('/api/chat', {'conversation_id': second, 'model': 'model-b', 'messages': [{'role': 'user', 'content': 'Another question'}]})
        listing = self.post('/api/conversations', {'action': 'list'})['conversations']
        self.assertEqual({item['id'] for item in listing}, {first, second})
        messages = self.post('/api/conversations', {'action': 'load', 'id': first})['messages']
        self.assertEqual(messages, [{'role': 'user', 'content': 'First question'}, {'role': 'assistant', 'content': 'First answer'}])
        with patch('assistant.chat', return_value='Follow-up answer'):
            self.post('/api/chat', {'conversation_id': first, 'model': 'model-a', 'messages': messages + [{'role': 'user', 'content': 'Follow-up'}]})
        self.assertEqual(len(conversations.load(first)), 4)
        self.assertEqual(len(conversations.load(second)), 2)

    def test_alert_history_endpoint_and_pagination(self):
        with patch('alerts.kraken._pair', return_value=('BTC-USD', {'key': 'XXBTZUSD'})):
            for i in range(22):
                alerts.create('BTC-USD', str(100 + i), 15, 'none', 'Test')
        alerts.cancel(1)
        with urlopen(self.base + '/api/alert-history', timeout=5) as response:
            first = json.load(response)
        self.assertEqual(len(first['changes']), 20)
        self.assertEqual(first['next_offset'], 20)
        with urlopen(self.base + '/api/alert-history?offset=20', timeout=5) as response:
            second = json.load(response)
        self.assertEqual(len(second['changes']), 3)
        self.assertIsNone(second['next_offset'])
        with urlopen(self.base + '/api/alert-history?product=btc&action=cancelled', timeout=5) as response:
            filtered = json.load(response)
        self.assertEqual([(item['alert_id'], item['action']) for item in filtered['changes']], [(1, 'cancelled')])
        with urlopen(self.base + '/api/alert-history?product=ETH', timeout=5) as response:
            self.assertEqual(json.load(response)['changes'], [])
        with self.assertRaises(HTTPError) as error:
            urlopen(self.base + '/api/alert-history?action=unknown', timeout=5)
        self.assertEqual(error.exception.code, 400)
        with self.assertRaises(HTTPError) as error:
            urlopen(self.base + '/api/alert-history?offset=-1', timeout=5)
        self.assertEqual(error.exception.code, 400)

    def test_email_settings_and_test_require_local_post(self):
        with patch('email_notifications.keyring.set_password'):
            settings = self.post('/api/alert-email', {'action': 'save', 'sender': 'sender@gmail.com', 'recipient': 'recipient@example.com', 'password': 'secret'})
        self.assertTrue(settings['enabled'])
        self.assertNotIn('secret', json.dumps(settings))
        with patch('email_notifications._send') as send:
            self.assertTrue(self.post('/api/alert-email', {'action': 'test'})['sent'])
        send.assert_called_once()
        self.assertFalse(self.post('/api/alert-email', {'action': 'disable'})['enabled'])
        req = Request(self.base + '/api/alert-email', data=b'{"action":"test"}', headers={'Content-Type': 'application/json', 'Origin': 'http://attacker.invalid'})
        with self.assertRaises(HTTPError) as error:
            urlopen(req, timeout=5)
        self.assertEqual(error.exception.code, 403)

    def test_hide_triggered_alert_endpoint(self):
        with patch('alerts.kraken._pair', return_value=('BTC-USD', {'key': 'XXBTZUSD'})):
            ident = alerts.create('BTC-USD', '100', 1, 'none', '')
        with self.assertRaises(HTTPError):
            self.post('/api/alerts', {'action': 'hide', 'id': ident})
        alerts._update(alerts.snapshot()['alerts'][0], {'state': 'triggered'}, 3000)
        self.assertTrue(self.post('/api/alerts', {'action': 'hide', 'id': ident})['hidden'])
        with urlopen(self.base + '/api/alert-history?action=hidden', timeout=5) as response:
            self.assertEqual(json.load(response)['changes'][0]['alert_id'], ident)

    def test_missing_or_invalid_conversation(self):
        with self.assertRaises(ValueError): conversations.valid_id('bad-id')
        with self.assertRaises(LookupError): conversations.load(str(uuid.uuid4()))

    def test_failed_assistant_request_keeps_user_message_after_restart(self):
        ident = str(uuid.uuid4())
        with patch('assistant.chat', side_effect=RuntimeError('Temporary failure')):
            with self.assertRaises(HTTPError) as caught:
                self.post('/api/chat', {'conversation_id': ident, 'model': 'model-a', 'messages': [{'role': 'user', 'content': 'Keep this question'}]})
        self.assertEqual(json.load(caught.exception)['user_message_saved'], True)
        self.server.shutdown()
        self.server.server_close()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f'http://127.0.0.1:{self.server.server_port}'
        self.assertEqual(self.post('/api/conversations', {'action': 'load', 'id': ident})['messages'], [{'role': 'user', 'content': 'Keep this question'}])

    def test_followup_accepts_long_prior_assistant_reply_with_a_new_model(self):
        ident = str(uuid.uuid4())
        long_reply = 'A' * 13411
        conversations.save_message(ident, 'user', 'First question')
        conversations.save_message(ident, 'assistant', long_reply, 'old-model')
        messages = conversations.load(ident) + [{'role': 'user', 'content': 'Follow-up'}]
        with patch('assistant.chat', return_value='Done') as chat:
            self.assertEqual(self.post('/api/chat', {'conversation_id': ident, 'model': 'new-model', 'messages': messages})['reply'], 'Done')
        self.assertEqual(chat.call_args.args[0][1]['content'], long_reply)
        self.assertEqual(conversations.load(ident)[-2:], [{'role': 'user', 'content': 'Follow-up'}, {'role': 'assistant', 'content': 'Done'}])

    def test_invalid_chat_context_explains_error_without_saving_message(self):
        ident = str(uuid.uuid4())
        messages = [{'role': 'assistant', 'content': 'A' * 30001}, {'role': 'user', 'content': 'Follow-up'}]
        with self.assertRaises(HTTPError) as error:
            self.post('/api/chat', {'conversation_id': ident, 'model': 'model', 'messages': messages})
        body = json.load(error.exception)
        self.assertIn('overly long', body['error'])
        self.assertFalse(body['user_message_saved'])
        with self.assertRaises(LookupError):
            conversations.load(ident)

    def test_market_view_restores_saved_selection(self):
        self.assertEqual(self.post('/api/view-settings', {'action': 'get'}), {'product': 'BTC-USD', 'window': '24h'})
        self.post('/api/view-settings', {'action': 'save', 'product': 'eth-usd', 'window': '7d'})
        self.assertEqual(self.post('/api/view-settings', {'action': 'get'}), {'product': 'ETH-USD', 'window': '7d'})
        self.assertEqual(self.post('/api/view-settings', {'action': 'get_model'}), {'model': ''})
        self.post('/api/view-settings', {'action': 'save_model', 'model': 'gpt-6.3-astra'})
        self.assertEqual(self.post('/api/view-settings', {'action': 'get_model'}), {'model': 'gpt-6.3-astra'})


if __name__ == '__main__': unittest.main()
