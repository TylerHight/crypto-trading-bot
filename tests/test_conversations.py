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

    def test_market_view_restores_saved_selection(self):
        self.assertEqual(self.post('/api/view-settings', {'action': 'get'}), {'product': 'BTC-USD', 'window': '24h'})
        self.post('/api/view-settings', {'action': 'save', 'product': 'eth-usd', 'window': '7d'})
        self.assertEqual(self.post('/api/view-settings', {'action': 'get'}), {'product': 'ETH-USD', 'window': '7d'})
        self.assertEqual(self.post('/api/view-settings', {'action': 'get_model'}), {'model': ''})
        self.post('/api/view-settings', {'action': 'save_model', 'model': 'gpt-6.3-astra'})
        self.assertEqual(self.post('/api/view-settings', {'action': 'get_model'}), {'model': 'gpt-6.3-astra'})


if __name__ == '__main__': unittest.main()
