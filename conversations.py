"""Local conversation history, independent of OpenAI response storage."""
import time
import uuid
from contextlib import closing

import cache


def valid_id(value):
    if not isinstance(value, str):
        raise ValueError('Invalid conversation ID')
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError):
        raise ValueError('Invalid conversation ID') from None
    if str(parsed) != value or parsed.version != 4:
        raise ValueError('Invalid conversation ID')
    return value


def save_message(conversation_id, role, content, model=None):
    conversation_id = valid_id(conversation_id)
    if role not in ('user', 'assistant') or not isinstance(content, str) or not content:
        raise ValueError('Invalid message')
    now = time.time()
    title = ' '.join(content.split())[:80] or 'New conversation'
    with closing(cache.connect()) as db, db:
        db.execute('INSERT OR IGNORE INTO conversations (id, title, created_at, updated_at) VALUES (?, ?, ?, ?)', (conversation_id, title, now, now))
        db.execute('INSERT INTO chat_messages (conversation_id, role, content, created_at, model) VALUES (?, ?, ?, ?, ?)',
                   (conversation_id, role, content, now, model))
        db.execute('UPDATE conversations SET updated_at = ? WHERE id = ?', (now, conversation_id))


def list_conversations():
    with closing(cache.connect()) as db:
        rows = db.execute('SELECT id, title, updated_at FROM conversations ORDER BY updated_at DESC, id').fetchall()
    return [dict(zip(('id', 'title', 'updated_at'), row)) for row in rows]


def load(conversation_id):
    conversation_id = valid_id(conversation_id)
    with closing(cache.connect()) as db:
        if not db.execute('SELECT 1 FROM conversations WHERE id = ?', (conversation_id,)).fetchone():
            raise LookupError('Conversation not found')
        rows = db.execute('SELECT role, content FROM chat_messages WHERE conversation_id = ? ORDER BY id', (conversation_id,)).fetchall()
    return [dict(zip(('role', 'content'), row)) for row in rows]
