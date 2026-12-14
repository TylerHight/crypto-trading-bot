import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from urllib.request import urlopen

import assistant
import chatgpt_auth


class PlanTests(unittest.TestCase):
    def test_oauth_callback_stores_credentials_and_filters_status(self):
        storage = {}
        def read(service, key): return storage.get(key)
        def write(service, key, value): storage[key] = value
        with patch.object(chatgpt_auth.keyring, 'get_password', side_effect=read), \
             patch.object(chatgpt_auth.keyring, 'set_password', side_effect=write), \
             patch.object(chatgpt_auth, '_post', return_value={'id_token': 'signed', 'access_token': 'secret-access', 'refresh_token': 'secret-refresh', 'scope': 'openid chatgpt.tokens.use.direct', 'expires_in': 3600}), \
             patch.object(chatgpt_auth.jwt, 'PyJWKClient', return_value=SimpleNamespace(get_signing_key_from_jwt=lambda token: SimpleNamespace(key='key'))):
            url = chatgpt_auth.start()
            params = parse_qs(urlsplit(url).query)
            self.assertEqual(params['client_id'], ['dynamic_agent_client'])
            with patch.object(chatgpt_auth.jwt, 'decode', return_value={'sub': 'user', 'nonce': params['nonce'][0], 'email': 'test@example.com'}):
                callback = params['redirect_uri'][0] + '?state=' + params['state'][0] + '&code=code&client_id=issued'
                with urlopen(callback, timeout=5) as response:
                    self.assertEqual(response.status, 200)
            status = chatgpt_auth.status()
            self.assertTrue(status['connected'])
            self.assertNotIn('secret', json.dumps(status))
            self.assertEqual(chatgpt_auth.access_token(), 'secret-access')
            self.assertEqual(chatgpt_auth._read('profile')['client_id'], 'issued')

    def test_chat_uses_stream_and_namespace(self):
        response = SimpleNamespace(status='completed', output=[], output_text='Hello')
        class Stream:
            def __enter__(self): return iter([SimpleNamespace(type='response.completed', response=response)])
            def __exit__(self, *args): pass
        calls = []
        api = SimpleNamespace(create=lambda **kwargs: calls.append(kwargs) or Stream())
        with patch('assistant.prompt_settings.get_prompt', return_value='Keep replies concise.'):
            reply = assistant.chat([{'role': 'user', 'content': 'Hi'}], model='test-model', client=SimpleNamespace(responses=api))
        self.assertEqual(reply, 'Hello')
        self.assertTrue(calls[0]['stream'])
        self.assertFalse(calls[0]['store'])
        self.assertEqual(calls[0]['model'], 'test-model')
        self.assertEqual(calls[0]['tools'][0]['type'], 'namespace')
        self.assertNotIn('max_output_tokens', calls[0])
        self.assertIn('Keep replies concise.', calls[0]['instructions'])
        self.assertIn(assistant.INSTRUCTIONS, calls[0]['instructions'])

    def test_streamed_tool_call_and_text_with_empty_completion_output(self):
        class Item:
            type = 'function_call'
            name = 'screen_kraken_markets'
            arguments = '{"search":"BTC","quote":"USD","sort":"trades","offset":0,"limit":5}'
            call_id = 'call-1'
            def model_dump(self, **kwargs):
                return {'type': self.type, 'name': self.name, 'namespace': 'market', 'arguments': self.arguments, 'call_id': self.call_id}
        completed = SimpleNamespace(status='completed', output=[], output_text='')
        class Stream:
            def __init__(self, events): self.events = events
            def __enter__(self): return iter(self.events)
            def __exit__(self, *args): pass
        calls = []
        def create(**kwargs):
            calls.append(kwargs.copy())
            if len(calls) == 1:
                return Stream([SimpleNamespace(type='response.output_item.done', output_index=0, item=Item()), SimpleNamespace(type='response.completed', response=completed)])
            return Stream([SimpleNamespace(type='response.output_text.delta', delta='Market data ready.'), SimpleNamespace(type='response.completed', response=completed)])
        with patch('assistant.prompt_settings.get_prompt', return_value=''), patch('assistant.run_tool', return_value={'markets': []}) as tool:
            text = assistant.chat([{'role': 'user', 'content': 'Check BTC'}], model='test-model', client=SimpleNamespace(responses=SimpleNamespace(create=create)))
        self.assertEqual(text, 'Market data ready.')
        tool.assert_called_once()
        self.assertEqual(calls[1]['input'][-1]['type'], 'function_call_output')
        self.assertEqual(calls[1]['input'][-1]['call_id'], 'call-1')


if __name__ == '__main__': unittest.main()
