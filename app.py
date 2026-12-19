"""Local read-only web interface for Coinbase product prices."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import assistant
import cache
import market
import chatgpt_auth
import conversations
import prompt_settings
import watchlist
import kraken
import view_settings
import alerts
import research_history
import email_notifications
import paper
import alert_automation

ROOT = Path(__file__).resolve().parent
ASSETS = {"/": ("index.html", "text/html; charset=utf-8"),
          "/style.css": ("style.css", "text/css; charset=utf-8"),
          "/chart.css": ("chart.css", "text/css; charset=utf-8"),
          "/chat.css": ("chat.css", "text/css; charset=utf-8"),
          "/overlay.css": ("overlay.css", "text/css; charset=utf-8"),
          "/vendor/marked.umd.js": ("vendor/marked.umd.js", "text/javascript; charset=utf-8"),
          "/vendor/purify.min.js": ("vendor/purify.min.js", "text/javascript; charset=utf-8"),
          "/chat.js": ("chat.js", "text/javascript; charset=utf-8"),
          "/watchlist.js": ("watchlist.js", "text/javascript; charset=utf-8"),
          "/alerts.js": ("alerts.js", "text/javascript; charset=utf-8"),
          "/paper.js": ("paper.js", "text/javascript; charset=utf-8"),
          "/paper.css": ("paper.css", "text/css; charset=utf-8"),
          "/app.js": ("app.js", "text/javascript; charset=utf-8")}


class Handler(BaseHTTPRequestHandler):
    def send_body(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def json_response(self, status, data):
        self.send_body(status, "application/json; charset=utf-8", json.dumps(data).encode())

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path in ASSETS:
            filename, content_type = ASSETS[url.path]
            self.send_body(200, content_type, (ROOT / "static" / filename).read_bytes())
            return
        if url.path == '/api/watchlist':
            self.json_response(200, {'watchlist': watchlist.get_watchlist()})
            return
        if url.path == '/api/alerts':
            self.json_response(200, alerts.snapshot())
            return
        if url.path == '/api/alert-automation':
            self.json_response(200, alert_automation.status())
            return
        if url.path == '/api/paper':
            self.json_response(200, paper.snapshot(include_cash_history=True))
            return
        if url.path == '/api/alert-history':
            try:
                params = parse_qs(url.query)
                offset = int(params.get('offset', ['0'])[0])
                self.json_response(200, research_history.alert_changes(limit=20, offset=offset,
                    product_contains=params.get('product', [None])[0], action=params.get('action', [None])[0]))
            except (ValueError, TypeError):
                self.json_response(400, {'error': 'Invalid alert history page.'})
            return
        if url.path not in ("/api/product", "/api/history"):
            self.json_response(404, {"error": "Not found"})
            return
        params = parse_qs(url.query)
        product = params.get("product", [""])[0]
        try:
            if url.path == "/api/product":
                data = kraken.product_data(product)
            else:
                window = params.get("window", ["24h"])[0]
                around = params.get('around', [None])[0]
                data = kraken.history_data(product, window) if around is None else kraken.history_around(product, window, float(around))
            self.json_response(200, data)
        except HTTPError as error:
            status = 404 if error.code == 404 else 502
            message = "Product not found on Kraken." if status == 404 else "Kraken could not complete the request."
            self.json_response(status, {"error": message})
        except ValueError as error:
            self.json_response(400, {"error": str(error)})
        except (URLError, TimeoutError, OSError):
            self.json_response(502, {"error": "Could not reach Kraken. Please try again."})

    def do_POST(self):
        if self.path not in ("/api/chat", "/api/chatgpt", "/api/conversations", "/api/prompt", "/api/view-settings", "/api/alerts", "/api/alert-email", "/api/paper", "/api/alert-automation"):
            self.json_response(404, {"error": "Not found"})
            return
        host = self.headers.get("Host", "")
        origin = self.headers.get("Origin", "")
        if host not in (f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}") or origin != f"http://{host}":
            self.json_response(403, {"error": "Request must come from the local app."})
            return
        if self.headers.get_content_type() != "application/json":
            self.json_response(415, {"error": "Expected JSON."})
            return
        user_message_saved = False
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 240000:
                raise ValueError("Chat request is too large or empty.")
            body = json.loads(self.rfile.read(length))
            if self.path == '/api/alert-automation':
                if isinstance(body, dict) and body.get('action') == 'set' and set(body) == {'action', 'enabled'}:
                    result = alert_automation.set_enabled(body['enabled'])
                elif isinstance(body, dict) and body.get('action') == 'retry' and set(body) == {'action', 'event_id'}:
                    alert_automation.retry(body['event_id'])
                    result = alert_automation.status()
                else:
                    raise ValueError('Invalid automation request.')
                self.json_response(200, result)
                return
            if self.path == '/api/paper':
                if not isinstance(body, dict):
                    raise ValueError('Invalid paper order request.')
                action = body.get('action')
                if action == 'place' and {'action', 'product', 'quantity', 'entry_type', 'entry_price', 'budget', 'stop_loss', 'take_profit'} <= set(body) <= {'action', 'product', 'quantity', 'entry_type', 'entry_price', 'budget', 'stop_loss', 'take_profit', 'strategy', 'rationale', 'max_hold_minutes'}:
                    result = paper.place(**{key: value for key, value in body.items() if key != 'action'})
                elif action in ('cancel', 'close') and set(body) == {'action', 'id'}:
                    result = paper.manage(body['id'], action)
                elif action == 'set_cash' and set(body) == {'action', 'amount'}:
                    result = paper.set_cash(body['amount'])
                else:
                    raise ValueError('Invalid paper order request.')
                self.json_response(200, result)
                return
            if self.path == '/api/alert-email':
                if not isinstance(body, dict):
                    raise ValueError('Invalid request.')
                if body.get('action') == 'status' and set(body) == {'action'}:
                    result = email_notifications.status()
                elif body.get('action') == 'save' and set(body) == {'action', 'sender', 'recipient', 'password'}:
                    result = email_notifications.save(body['sender'], body['recipient'], body['password'])
                elif body.get('action') == 'disable' and set(body) == {'action'}:
                    result = email_notifications.disable()
                elif body.get('action') == 'test' and set(body) == {'action'}:
                    result = email_notifications.send_test()
                elif body.get('action') == 'retry' and set(body) == {'action'}:
                    result = email_notifications.retry_failed()
                else:
                    raise ValueError('Invalid request.')
                self.json_response(200, result)
                return
            if self.path == '/api/alerts':
                if not isinstance(body, dict):
                    raise ValueError('Invalid alert request')
                if body.get('action') == 'create' and set(body) == {'action', 'product', 'threshold', 'hold_minutes', 'confirmation', 'rationale'}:
                    ident = alerts.create(body['product'], body['threshold'], body['hold_minutes'], body['confirmation'], body['rationale'])
                    self.json_response(200, {'id': ident})
                elif body.get('action') == 'edit' and set(body) == {'action', 'id', 'product', 'threshold', 'hold_minutes', 'confirmation', 'rationale'}:
                    alerts.edit(body['id'], body['product'], body['threshold'], body['hold_minutes'], body['confirmation'], body['rationale'])
                    self.json_response(200, {'updated': True})
                elif body.get('action') == 'cancel' and set(body) == {'action', 'id'}:
                    alerts.cancel(body['id'])
                    self.json_response(200, {'cancelled': True})
                elif body.get('action') == 'hide' and set(body) == {'action', 'id'}:
                    alerts.hide_triggered(body['id'])
                    self.json_response(200, {'hidden': True})
                else:
                    raise ValueError('Invalid alert request')
                return
            if self.path == '/api/view-settings':
                if not isinstance(body, dict):
                    raise ValueError('Invalid request')
                if body.get('action') == 'get' and set(body) == {'action'}:
                    settings = view_settings.get()
                elif body.get('action') == 'save' and set(body) == {'action', 'product', 'window'}:
                    settings = view_settings.save(body['product'], body['window'])
                elif body.get('action') == 'get_model' and set(body) == {'action'}:
                    settings = {'model': view_settings.get_model()}
                elif body.get('action') == 'save_model' and set(body) == {'action', 'model'}:
                    settings = {'model': view_settings.save_model(body['model'])}
                else:
                    raise ValueError('Invalid request')
                self.json_response(200, settings)
                return
            if self.path == '/api/prompt':
                if not isinstance(body, dict):
                    raise ValueError('Invalid request')
                if body.get('action') == 'get' and set(body) == {'action'}:
                    prompt = prompt_settings.get_prompt()
                elif body.get('action') == 'save' and set(body) == {'action', 'prompt'}:
                    prompt = prompt_settings.save_prompt(body['prompt'])
                elif body.get('action') == 'reset' and set(body) == {'action'}:
                    prompt = prompt_settings.reset_prompt()
                else:
                    raise ValueError('Invalid request')
                self.json_response(200, {'prompt': prompt})
                return
            if self.path == '/api/conversations':
                if not isinstance(body, dict):
                    raise ValueError('Invalid request')
                if body.get('action') == 'list' and set(body) == {'action'}:
                    self.json_response(200, {'conversations': conversations.list_conversations()})
                elif body.get('action') == 'load' and set(body) == {'action', 'id'}:
                    self.json_response(200, {'messages': conversations.load(body['id'])})
                else:
                    raise ValueError('Invalid request')
                return
            if self.path == "/api/chatgpt":
                if not isinstance(body, dict) or set(body) != {'action'}:
                    raise ValueError('Invalid request')
                if body['action'] == 'status':
                    result = chatgpt_auth.status()
                elif body['action'] == 'start':
                    result = {'url': chatgpt_auth.start()}
                elif body['action'] == 'models':
                    result = {'models': chatgpt_auth.models()}
                elif body['action'] == 'disconnect':
                    result = chatgpt_auth.disconnect()
                else:
                    raise ValueError('Invalid request')
                self.json_response(200, result)
                return
            messages = body.get("messages")
            if not isinstance(messages, list) or not 1 <= len(messages) <= 20:
                raise ValueError("Provide between 1 and 20 messages.")
            if any(not isinstance(m, dict) or set(m) != {"role", "content"} or m["role"] not in ("user", "assistant") or not isinstance(m["content"], str) or not 1 <= len(m["content"]) <= (4000 if m["role"] == "user" else 30000) for m in messages) or messages[-1]["role"] != "user":
                self.json_response(400, {'error': 'The conversation contains an invalid or overly long message. Refresh the app and try again.', 'user_message_saved': False})
                return
            conversation_id = conversations.valid_id(body.get('conversation_id'))
            model = body.get('model')
            if not isinstance(model, str) or not model or len(model) > 128:
                raise ValueError('Select a model')
            conversations.save_message(conversation_id, 'user', messages[-1]['content'])
            user_message_saved = True
            reply = assistant.chat(messages, model=body.get('model'))
            conversations.save_message(conversation_id, 'assistant', reply, model)
            self.json_response(200, {"reply": reply, 'conversation_id': conversation_id})
        except LookupError:
            self.json_response(404, {'error': 'Conversation not found.'})
        except (ValueError, TypeError, AttributeError, UnicodeDecodeError) as error:
            message = str(error) if self.path in ('/api/alerts', '/api/alert-email', '/api/paper') and isinstance(error, ValueError) else 'Invalid request.'
            self.json_response(400, {"error": message, 'user_message_saved': user_message_saved})
        except RuntimeError as error:
            self.json_response(503, {"error": str(error), 'user_message_saved': user_message_saved})
        except Exception:
            if self.path == '/api/paper':
                self.json_response(502, {'error': 'Unable to complete the paper order request. Check the Kraken connection and refresh the wallet.'})
                return
            self.json_response(502, {"error": "Unable to complete the OpenAI request. Check your ChatGPT connection and plan limits, then try again.", 'user_message_saved': user_message_saved})


if __name__ == "__main__":
    cache.initialize()
    server = ThreadingHTTPServer(("127.0.0.1", 8000), Handler)
    print("Open http://127.0.0.1:8000 (press Ctrl+C to stop)", flush=True)
    try:
        alerts.start_worker()
        email_notifications.start_worker()
        paper.start_worker()
        alert_automation.start_worker()
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
