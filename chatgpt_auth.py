"""Local ChatGPT plan authorization using OAuth, PKCE, and OS credential storage."""
import base64
import hashlib
import json
import secrets
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen

import jwt
import keyring

SERVICE = 'spotlight-chatgpt-plan'
AUTH = 'https://auth.openai.com/api/accounts/authorize'
TOKEN = 'https://auth.openai.com/api/accounts/oauth/token'
RESOURCE = 'https://api.openai.com/v1'
_lock = threading.RLock()
_state = {'pending': False, 'error': None}


def _read(name):
    value = keyring.get_password(SERVICE, name)
    if not value:
        return None
    record = json.loads(value)
    if isinstance(record, dict) and record.get('_chunks'):
        pieces = [keyring.get_password(SERVICE, f"{name}:{record['_chunks']}:{i}") for i in range(record['count'])]
        if any(piece is None for piece in pieces):
            raise RuntimeError('Stored ChatGPT credentials are incomplete. Reconnect in Settings.')
        return json.loads(''.join(pieces))
    return record


def _write(name, value):
    # Windows Credential Manager has a small per-secret size limit. Write chunks
    # first, then atomically switch the index so a partial write keeps the old set.
    previous = keyring.get_password(SERVICE, name)
    previous = json.loads(previous) if previous else None
    serialized = json.dumps(value, ensure_ascii=True)
    chunk_id = uuid.uuid4().hex
    chunks = [serialized[i:i + 800] for i in range(0, len(serialized), 800)]
    for i, chunk in enumerate(chunks):
        keyring.set_password(SERVICE, f'{name}:{chunk_id}:{i}', chunk)
    keyring.set_password(SERVICE, name, json.dumps({'_chunks': chunk_id, 'count': len(chunks)}))
    if isinstance(previous, dict) and previous.get('_chunks'):
        for i in range(previous['count']):
            try:
                keyring.delete_password(SERVICE, f"{name}:{previous['_chunks']}:{i}")
            except keyring.errors.KeyringError:
                pass


def _post(url, values):
    req = Request(url, data=urlencode(values).encode(), headers={'Accept': 'application/json'})
    with urlopen(req, timeout=20) as response:
        return json.load(response)


def status():
    with _lock:
        profile = _read('profile')
        return {'connected': bool(profile and profile.get('access_token') and 'chatgpt.tokens.use.direct' in profile.get('scopes', [])),
                'email': profile.get('email') if profile else None, 'pending': _state['pending'], 'error': _state['error']}


def start():
    with _lock:
        if _state['pending']:
            raise ValueError('A sign-in attempt is already in progress.')
        config = _read('config') or {'host_id': 'urn:uuid:' + str(uuid.uuid4())}
        _write('config', config)
        existing = _read('profile')
        state, nonce, verifier = secrets.token_urlsafe(32), secrets.token_urlsafe(32), secrets.token_urlsafe(64)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b'=').decode()

        class Callback(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                url = urlsplit(self.path)
                params = parse_qs(url.query)
                if url.path != '/auth/callback' or not secrets.compare_digest(params.get('state', [''])[0], state):
                    self.send_error(400)
                    return
                try:
                    if params.get('error'):
                        raise ValueError('Authorization was declined or failed.')
                    code = params.get('code', [''])[0]
                    supplied_id = params.get('client_id', [''])[0]
                    client_id = existing.get('client_id') if existing else supplied_id
                    if not code or not client_id or (existing and supplied_id and supplied_id != client_id):
                        raise ValueError('The authorization response was incomplete.')
                    # Preserve registration even if a one-time code expires during exchange.
                    if not existing:
                        _write('profile', {'client_id': client_id})
                    tokens = _post(TOKEN, {'grant_type': 'authorization_code', 'client_id': client_id, 'code': code,
                                          'code_verifier': verifier, 'redirect_uri': redirect, 'resource': RESOURCE})
                    id_token = tokens.get('id_token')
                    if not id_token:
                        raise ValueError('No identity token was returned.')
                    jwks = jwt.PyJWKClient('https://auth.openai.com/.well-known/jwks.json')
                    signing_key = jwks.get_signing_key_from_jwt(id_token).key
                    identity = jwt.decode(id_token, signing_key, algorithms=['RS256'], audience=client_id,
                                          issuer='https://auth.openai.com', options={'require': ['exp', 'iss', 'aud', 'sub']})
                    if not secrets.compare_digest(identity.get('nonce', ''), nonce):
                        raise ValueError('Identity verification failed.')
                    if existing and existing.get('subject') and identity['sub'] != existing['subject']:
                        raise ValueError('The account does not match the saved registration.')
                    scopes = tokens.get('scope', '').split()
                    if 'chatgpt.tokens.use.direct' not in scopes or not tokens.get('access_token') or not tokens.get('refresh_token'):
                        raise ValueError('ChatGPT plan usage was not granted.')
                    profile = {'client_id': client_id, 'subject': identity['sub'], 'email': identity.get('email'),
                               'id_token': id_token, 'access_token': tokens['access_token'], 'refresh_token': tokens['refresh_token'],
                               'scopes': scopes, 'expires_at': time.time() + int(tokens.get('expires_in', 3600))}
                    with _lock:
                        _write('profile', profile)
                        _state['error'] = None
                    text, code_status = 'Connected. You can close this tab and return to Spotlight.', 200
                except Exception:
                    with _lock:
                        _state['error'] = 'Sign-in did not complete. Check account eligibility and try again.'
                    text, code_status = 'Sign-in failed. Return to Spotlight and try again.', 400
                with _lock:
                    _state['pending'] = False
                body = text.encode()
                self.send_response(code_status)
                self.send_header('Content-Type', 'text/plain; charset=utf-8')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                threading.Thread(target=self.server.shutdown, daemon=True).start()

        server = HTTPServer(('127.0.0.1', 0), Callback)
        redirect = f'http://127.0.0.1:{server.server_port}/auth/callback'
        params = {'client_id': existing['client_id'] if existing else 'dynamic_agent_client',
                  'ext_agent_host_id': config['host_id'], 'response_type': 'code', 'redirect_uri': redirect,
                  'scope': 'openid profile email offline_access resource.invoke chatgpt.tokens.use.direct',
                  'resource': RESOURCE, 'state': state, 'nonce': nonce, 'code_challenge_method': 'S256', 'code_challenge': challenge}
        if not existing:
            params['agent_name_hint'] = 'Spotlight Crypto'
        _state.update(pending=True, error=None)
        def serve():
            timer = threading.Timer(300, server.shutdown)
            timer.start()
            try:
                server.serve_forever()
            finally:
                timer.cancel()
                server.server_close()
                with _lock:
                    if _state['pending']:
                        _state.update(pending=False, error='Sign-in timed out. Please try again.')
        threading.Thread(target=serve, daemon=True).start()
        return AUTH + '?' + urlencode(params)


def access_token():
    with _lock:
        profile = _read('profile')
        if not profile or 'chatgpt.tokens.use.direct' not in profile.get('scopes', []):
            raise RuntimeError('Connect your ChatGPT account and enable plan usage in Settings.')
        if profile['expires_at'] <= time.time() + 60:
            result = _post(TOKEN, {'grant_type': 'refresh_token', 'client_id': profile['client_id'],
                                   'refresh_token': profile['refresh_token'], 'resource': RESOURCE})
            profile['access_token'] = result['access_token']
            profile['refresh_token'] = result.get('refresh_token', profile['refresh_token'])
            profile['expires_at'] = time.time() + int(result.get('expires_in', 3600))
            if result.get('scope'):
                profile['scopes'] = result['scope'].split()
            _write('profile', profile)
            if 'chatgpt.tokens.use.direct' not in profile['scopes']:
                raise RuntimeError('ChatGPT plan permission is no longer active. Reconnect in Settings.')
        return profile['access_token']


def models():
    request = Request(RESOURCE + '/models', headers={'Authorization': 'Bearer ' + access_token()})
    with urlopen(request, timeout=20) as response:
        data = json.load(response)
    return [{'id': m['slug'], 'name': m.get('display_name', m['slug'])} for m in data.get('models', []) if m.get('visibility') == 'list' and m.get('slug')]


def disconnect():
    with _lock:
        if _state['pending']:
            raise ValueError('Wait for sign-in to finish before disconnecting.')
        profile = _read('profile')
        confirmed = True
        if profile and profile.get('refresh_token'):
            try:
                request = Request('https://auth.openai.com/api/accounts/oauth/revoke', data=urlencode({
                    'token': profile['refresh_token'], 'token_type_hint': 'refresh_token', 'client_id': profile['client_id']}).encode())
                with urlopen(request, timeout=15):
                    pass
            except Exception:
                confirmed = False
        if profile:
            _write('profile', {k: profile[k] for k in ('client_id', 'subject', 'email') if k in profile})
        return {'revoked': confirmed}
