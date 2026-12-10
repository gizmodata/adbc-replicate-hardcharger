"""Remove credentials from error text before it is printed (browse documents, plan failures).

Driver errors can quote what they were given: a connection URI with its password, an option value, a key. Every
secret the config holds is replaced by value, in each form it may appear in (as written, URL-encoded, JSON-escaped),
and a few shapes are redacted whatever their value: the password of a URI (`scheme://user:secret@host`),
`password=...`-style pairs and PEM private-key blocks.
"""

from __future__ import annotations

import json
import re
from urllib.parse import quote, quote_plus, unquote, urlsplit

REDACTED = "***"

# Option names (any part, case-insensitive) whose values are credentials.
_SECRET_NAME = re.compile(r"pass(word|phrase)?|pwd|secret|token|private_key|pkcs8|credential|api_key|access_key",
                          re.IGNORECASE)
_URI_PASSWORD = re.compile(r"(?P<head>[A-Za-z][A-Za-z0-9+.\-]*://[^/\s:@]*:)(?P<secret>[^@\s/]+)(?=@)")
_PAIR = re.compile(r"(?P<head>\b(?:password|passwd|pwd|token|secret|passphrase)\s*[=:]\s*)(?P<secret>[^\s&;,'\"]+)",
                   re.IGNORECASE)
_PEM = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)", re.DOTALL)
# Shorter values (e.g. "1", "on") are too likely to occur in an error by chance to be replaced by value.
_MIN_LENGTH = 4


def config_secrets(config) -> set[str]:
    """Every credential value in a parsed config: passwords, secret-looking options, URI passwords, webhook URLs
    and hash salts."""
    found: set[str] = set()

    def walk(value, name: str = "") -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                walk(value=item, name=str(key))
        elif isinstance(value, list):
            for item in value:
                walk(value=item, name=name)
        elif isinstance(value, str) and value:
            if _SECRET_NAME.search(name) or name in ("salt", "url"):
                found.add(value)
            if "://" in value:
                try:
                    password = urlsplit(url=value).password
                except ValueError:
                    password = None
                if password:
                    found.add(password)
                    found.add(unquote(string=password))

    data = config.model_dump() if hasattr(config, "model_dump") else config
    walk(value=data)
    return {s for s in found if len(s) >= _MIN_LENGTH}


def _forms(secret: str) -> set[str]:
    forms = {secret, quote(string=secret, safe=""), quote_plus(string=secret), json.dumps(obj=secret)[1:-1]}
    return {f for f in forms if len(f) >= _MIN_LENGTH}


def scrub(text: str | None, config=None, secrets: set[str] | None = None) -> str | None:
    """`text` with every credential of `config` (and `secrets`) replaced by ***, longest first, plus URI
    passwords, password=... pairs and PEM private keys whatever their value."""
    if not text:
        return text
    values = set(secrets or ())
    if config is not None:
        values |= config_secrets(config=config)
    for form in sorted({f for s in values for f in _forms(secret=s)}, key=len, reverse=True):
        text = text.replace(form, REDACTED)
    text = _PEM.sub(repl=REDACTED, string=text)
    text = _URI_PASSWORD.sub(repl=lambda m: m.group("head") + REDACTED, string=text)
    return _PAIR.sub(repl=lambda m: m.group("head") + REDACTED, string=text)
