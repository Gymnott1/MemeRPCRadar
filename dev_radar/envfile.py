"""Minimal .env loader (no python-dotenv dependency).

    KEY=value            # comments and blank lines ignored; `export KEY=...` accepted
    URL=wss://host/v2/${API_KEY}   # $VAR and ${VAR} expand from the environment / earlier lines

Existing environment variables win over the file. A variable whose value
references an unset or empty variable is left UNSET (not half-filled). Then
"missing key" shows up as a clean "not configured" instead of a broken URL.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

_REF = re.compile(r"\$(?:\{([A-Za-z_][A-Za-z0-9_]*)\}|([A-Za-z_][A-Za-z0-9_]*))")
DEFAULT_ENV_PATH = Path(__file__).resolve().parent.parent / ".env"


def parse_env(text: str) -> list[tuple[str, str]]:
    out = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        out.append((key, value))
    return out


def load_env(path: str | Path | None = None, *, environ: dict | None = None) -> dict[str, str]:
    """Load `path` (default: repo .env) into `environ` (default os.environ).
    Returns the variables this call set. A missing file is not an error."""
    env = os.environ if environ is None else environ
    p = Path(path) if path else DEFAULT_ENV_PATH
    if not p.is_file():
        return {}
    applied: dict[str, str] = {}
    for key, value in parse_env(p.read_text()):
        if env.get(key):
            continue  # real environment wins
        missing = False

        def sub(m: re.Match) -> str:
            nonlocal missing
            v = env.get(m.group(1) or m.group(2), "")
            missing = missing or not v
            return v

        expanded = _REF.sub(sub, value)
        if missing or not expanded:
            continue
        env[key] = expanded
        applied[key] = expanded
    return applied
