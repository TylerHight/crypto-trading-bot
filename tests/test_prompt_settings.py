import json
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import cache
import prompt_settings
from app import Handler


class PromptTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.db = patch.object(cache, 'DB_PATH', Path(self.folder.name) / 'db.sqlite3')
        self.db.start()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f'http://127.0.0.1:{self.server.server_port}'

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.db.stop()
        self.folder.cleanup()

    def post(self, data):
        request = Request(self.base + '/api/prompt', data=json.dumps(data).encode(), headers={'Content-Type': 'application/json', 'Origin': self.base})
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    def test_save_persist_blank_and_restore(self):
        self.assertEqual(self.post({'action': 'get'})[1]['prompt'], prompt_settings.DEFAULT_PROMPT)
        self.assertEqual(self.post({'action': 'save', 'prompt': 'Use short answers.'})[0], 200)
        self.assertEqual(self.post({'action': 'get'})[1]['prompt'], 'Use short answers.')
        self.assertEqual(self.post({'action': 'save', 'prompt': ''})[1]['prompt'], '')
        self.assertEqual(self.post({'action': 'get'})[1]['prompt'], '')
        self.assertEqual(self.post({'action': 'reset'})[1]['prompt'], prompt_settings.DEFAULT_PROMPT)
        self.assertEqual(self.post({'action': 'save', 'prompt': 'x' * 6001})[0], 400)


if __name__ == '__main__': unittest.main()
