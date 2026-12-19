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

    def test_broad_research_can_use_more_than_sixteen_tools(self):
        class Call:
            type = 'function_call'
            name = 'get_market_price'
            arguments = '{"product":"BTC-USD"}'
            def __init__(self, i): self.call_id = f'call-{i}'
            def model_dump(self, **kwargs):
                return {'type': self.type, 'name': self.name, 'arguments': self.arguments, 'call_id': self.call_id}
        class Stream:
            def __init__(self, events): self.events = events
            def __enter__(self): return iter(self.events)
            def __exit__(self, *args): pass
        calls = []
        def create(**kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                events = [SimpleNamespace(type='response.output_item.done', output_index=i, item=Call(i)) for i in range(17)]
                return Stream(events + [SimpleNamespace(type='response.completed', response=SimpleNamespace(status='completed', output=[], output_text=''))])
            return Stream([SimpleNamespace(type='response.completed', response=SimpleNamespace(status='completed', output=[], output_text='Research complete'))])
        with patch('assistant.prompt_settings.get_prompt', return_value=''), patch('assistant.run_tool', return_value={'price': '100'}) as tool:
            result = assistant.chat([{'role': 'user', 'content': 'Research'}], model='model', client=SimpleNamespace(responses=SimpleNamespace(create=create)))
        self.assertEqual(result, 'Research complete')
        self.assertEqual(tool.call_count, 17)

    def test_interrupted_response_reports_completed_action(self):
        class Call:
            type = 'function_call'; name = 'cancel_price_monitor'; arguments = '{"id":42}'; call_id = 'one'
            def model_dump(self, **kwargs): return {'type': self.type, 'name': self.name, 'arguments': self.arguments, 'call_id': self.call_id}
        class Stream:
            def __enter__(self): return iter([SimpleNamespace(type='response.output_item.done', output_index=0, item=Call()), SimpleNamespace(type='response.completed', response=SimpleNamespace(status='completed', output=[], output_text=''))])
            def __exit__(self, *args): pass
        calls = []
        def create(**kwargs):
            calls.append(kwargs)
            if len(calls) == 1: return Stream()
            raise RuntimeError('connection lost')
        with patch('assistant.prompt_settings.get_prompt', return_value=''), patch('assistant.run_tool', return_value={'cancelled': True, 'id': 42}):
            result = assistant.chat([{'role': 'user', 'content': 'Cancel alert'}], model='model', client=SimpleNamespace(responses=SimpleNamespace(create=create)))
        self.assertIn('cancel_price_monitor: completed (ID 42)', result)
        self.assertIn('incomplete', result)

    def test_tool_budget_requests_final_summary_and_does_not_execute_overflow(self):
        class Call:
            type = 'function_call'; name = 'get_market_price'; arguments = '{"product":"BTC-USD"}'
            def __init__(self, i): self.call_id = str(i)
            def model_dump(self, **kwargs): return {'type': self.type, 'name': self.name, 'arguments': self.arguments, 'call_id': self.call_id}
        class Stream:
            def __init__(self, events): self.events = events
            def __enter__(self): return iter(self.events)
            def __exit__(self, *args): pass
        requests = []
        def create(**kwargs):
            requests.append(kwargs.copy())
            if len(requests) == 1:
                events = [SimpleNamespace(type='response.output_item.done', output_index=i, item=Call(i)) for i in range(70)]
                return Stream(events + [SimpleNamespace(type='response.completed', response=SimpleNamespace(status='completed', output=[], output_text=''))])
            return Stream([SimpleNamespace(type='response.completed', response=SimpleNamespace(status='completed', output=[], output_text='Partial research'))])
        with patch('assistant.prompt_settings.get_prompt', return_value=''), patch('assistant.run_tool', return_value={'price': '100'}) as tool:
            result = assistant.chat([{'role': 'user', 'content': 'Research'}], model='model', client=SimpleNamespace(responses=SimpleNamespace(create=create)))
        self.assertEqual(result, 'Partial research')
        self.assertEqual(tool.call_count, 64)
        self.assertEqual(requests[1]['tool_choice'], 'none')
        self.assertEqual(sum('Tool budget exhausted' in item.get('output', '') for item in requests[1]['input'] if isinstance(item, dict)), 6)


if __name__ == '__main__': unittest.main()
