"""Plain HTTP JSON-RPC for history fetches (stdlib only: urllib in a worker thread).

`DEV_RADAR_HISTORY_RPC_URLS` lists HTTP(S) endpoints, comma/space/newline-separated.
They are used ONLY for history (tier-2 eth_getLogs and the few eth_calls around it),
so a slow archive query never competes with the live websocket. Each URL is its own
provider: `provider_key` = URL, so the getLogs range negotiation is cached per provider.
URLs are never logged in full (`redact_url`): keys often live in the path.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import urllib.error
import urllib.request
from typing import Any, Callable

from .rpc import RpcError, redact_url

ENV_VAR = "DEV_RADAR_HISTORY_RPC_URLS"


def parse_urls(raw: str | None) -> tuple[str, ...]:
    urls = tuple(u for u in (raw or "").replace(",", " ").split() if u)
    for u in urls:
        if not u.startswith(("http://", "https://")):
            raise ValueError(f"{ENV_VAR}: not an http(s) URL: {redact_url(u)}")
    return urls


class HttpRpc:
    def __init__(self, url: str, *, timeout: float = 30.0, post: Callable[[str, bytes, float], bytes] | None = None):
        self.url = url
        self.provider_key = url
        self.timeout = timeout
        self._post = post or _urllib_post
        self._ids = itertools.count(1)
        self.stats = {"calls": 0, "rate_limited": 0, "errors": 0}

    def __repr__(self) -> str:
        return f"HttpRpc({redact_url(self.url)})"

    async def call(self, method: str, params: list | None = None) -> Any:
        self.stats["calls"] += 1
        body = json.dumps({"jsonrpc": "2.0", "id": next(self._ids), "method": method, "params": params or []})
        try:
            raw = await asyncio.to_thread(self._post, self.url, body.encode(), self.timeout)
        except urllib.error.HTTPError as e:
            if e.code == 429:
                self.stats["rate_limited"] += 1
                raise RpcError(429, "too many requests") from None
            self.stats["errors"] += 1
            raise ConnectionError(f"HTTP {e.code} from {redact_url(self.url)}") from None
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            self.stats["errors"] += 1
            raise ConnectionError(f"{redact_url(self.url)}: {getattr(e, 'reason', e)}") from None
        msg = json.loads(raw)
        if "error" in msg:
            err = msg["error"] or {}
            e = RpcError(int(err.get("code", -1)), str(err.get("message", "")), err.get("data"))
            if e.is_rate_limit:
                self.stats["rate_limited"] += 1
            raise e
        return msg.get("result")

    def subscribe(self, kind: str, *params: Any):
        raise NotImplementedError("HTTP history providers do not support subscriptions")


def _urllib_post(url: str, body: bytes, timeout: float) -> bytes:
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json",
                                                         "User-Agent": "dev-radar"})  # fmt: skip
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - operator-configured URL
        return resp.read()


def history_rpcs(environ: dict | None = None) -> list[HttpRpc]:
    env = os.environ if environ is None else environ
    return [HttpRpc(u) for u in parse_urls(env.get(ENV_VAR))]


__all__ = ["HttpRpc", "history_rpcs", "parse_urls", "ENV_VAR"]
