"""Persistent user preferences for the assistant's default prompt."""
from contextlib import closing

import cache

DEFAULT_PROMPT = ("Help me understand crypto markets and explore trading ideas. "
                  "Explain your reasoning clearly, distinguish facts from assumptions, "
                  "and highlight relevant risks and uncertainty.")
MAX_PROMPT_LENGTH = 6000


def get_prompt():
    with closing(cache.connect()) as db:
        row = db.execute('SELECT value FROM app_settings WHERE key = ?', ('assistant_prompt',)).fetchone()
    return row[0] if row else DEFAULT_PROMPT


def save_prompt(value):
    if not isinstance(value, str) or len(value) > MAX_PROMPT_LENGTH:
        raise ValueError('Prompt must be text of at most 6000 characters.')
    with closing(cache.connect()) as db, db:
        db.execute('INSERT OR REPLACE INTO app_settings (key, value) VALUES (?, ?)', ('assistant_prompt', value))
    return value


def reset_prompt():
    with closing(cache.connect()) as db, db:
        db.execute('DELETE FROM app_settings WHERE key = ?', ('assistant_prompt',))
    return DEFAULT_PROMPT
