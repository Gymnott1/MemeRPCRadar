"""JSON-RPC over websocket, with subscriptions.

`RpcClient` is the protocol the rest of the listener depends on; tests swap in
a fake. `WebSocketRpc` is the real transport. Reconnection policy lives in the
listeners: on a dropped socket every pending call and subscription raises
ConnectionError, and the next call reconnects.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import random
from typing import Any, AsyncIterator, Awaitable, Callable, Protocol
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

# Errors a listener should back off and retry on.
TRANSIENT_ERRORS = (ConnectionError, asyncio.TimeoutError, OSError)


class RpcError(Exception):
    def __init__(self, code: int, message: str, data: Any = None):
        super().__init__(f"RPC error {code}: {message}")
        self.code = code
        self.message = message
        self.data = data

    @property
    def is_revert(self) -> bool:
        """EVM execution reverted (as opposed to a node/transport problem)."""
        return self.code == 3 or "revert" in self.message.lower()

    @property
    def is_rate_limit(self) -> bool:
        """Provider throughput limit: back off and retry the same request."""
        m = self.message.lower()
        return self.code == 429 or any(k in m for k in _RATE_LIMIT_HINTS)


_RATE_LIMIT_HINTS = ("compute units per second", "rate limit", "too many requests", "throughput")


def redact_url(url: str) -> str:
    """scheme://host only: provider URLs often carry an API key in the path or query."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.hostname or '?'}/…" if parts.scheme else "<url>"


class RpcClient(Protocol):
    async def call(self, method: str, params: list | None = None) -> Any: ...

    def subscribe(self, kind: str, *params: Any) -> AsyncIterator[Any]: ...


class _Closed:
    def __init__(self, exc: BaseException):
        self.exc = exc


def _default_connect(url: str) -> Awaitable[Any]:
    import websockets  # imported lazily so tests and replay don't need it

    return websockets.connect(url, max_size=2**26, ping_interval=20, ping_timeout=20)


class WebSocketRpc:
    def __init__(
        self,
        url: str,
        *,
        backup_urls: tuple[str, ...] = (),
        request_timeout: float = 15.0,
        connect: Callable[[str], Awaitable[Any]] = _default_connect,
        rate_limit_retries: int = 5,
    ):
        if not url:
            raise ValueError("websocket URL is empty (set DEV_RADAR_WS_URL?)")
        self.urls = (url, *(u for u in backup_urls if u and u != url))
        self._url_index = 0
        self.stats = {"calls": 0, "rate_limited": 0}
        self.request_timeout = request_timeout
        self.rate_limit_retries = rate_limit_retries
        self._connect = connect
        self._ws: Any = None
        self._reader: asyncio.Task | None = None
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future] = {}
        self._subs: dict[str, asyncio.Queue] = {}
        self._early: dict[str, list[Any]] = {}  # notifications that beat eth_subscribe's response
        self._lock = asyncio.Lock()

    @property
    def url(self) -> str:
        return self.urls[self._url_index]

    @property
    def provider_key(self) -> str:
        """Identifies the provider for per-provider caches (never logged: it may hold an API key)."""
        return self.url

    async def __aenter__(self) -> "WebSocketRpc":
        await self._ensure()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    async def reconnect(self) -> None:
        """Drop the socket: pending calls and subscriptions fail; the next call reconnects."""
        await self.close()

    def failover(self) -> bool:
        """Switch to the next configured URL. False if there is no other URL."""
        if len(self.urls) < 2:
            return False
        self._url_index = (self._url_index + 1) % len(self.urls)
        log.warning("failing over to provider #%d (%s)", self._url_index, redact_url(self.url))
        return True

    async def close(self) -> None:
        ws, self._ws = self._ws, None
        if self._reader:
            self._reader.cancel()
        if ws is not None:
            await ws.close()
        self._fail_all(ConnectionError("closed"))

    async def _ensure(self) -> None:
        async with self._lock:
            if self._ws is not None:
                return
            log.info("connecting to %s", redact_url(self.url))
            ws = await self._connect(self.url)
            self._ws = ws
            self._reader = asyncio.create_task(self._read_loop(ws))

    async def _read_loop(self, ws: Any) -> None:
        try:
            async for msg in ws:
                self._dispatch(json.loads(msg))
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - any socket failure ends the connection
            log.warning("websocket read failed: %s", e)
        finally:
            if self._ws is ws:
                self._ws = None
                self._fail_all(ConnectionError("websocket closed"))

    def _fail_all(self, exc: BaseException) -> None:
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(exc)
        self._pending.clear()
        for q in self._subs.values():
            q.put_nowait(_Closed(exc))
        self._subs.clear()
        self._early.clear()

    def _dispatch(self, msg: Any) -> None:
        if isinstance(msg, list):
            for m in msg:
                self._dispatch(m)
            return
        if msg.get("method") == "eth_subscription":
            p = msg["params"]
            q = self._subs.get(p["subscription"])
            if q is not None:
                q.put_nowait(p["result"])
            else:
                buf = self._early.setdefault(p["subscription"], [])
                if len(buf) < 1000:
                    buf.append(p["result"])
            return
        fut = self._pending.pop(msg.get("id"), None)
        if fut is None or fut.done():
            return
        if "error" in msg:
            e = msg["error"]
            fut.set_exception(RpcError(e.get("code", 0), e.get("message", ""), e.get("data")))
        else:
            fut.set_result(msg.get("result"))

    async def call(self, method: str, params: list | None = None) -> Any:
        """One request; provider rate-limit errors are retried with jittered backoff."""
        delay = 0.25
        for attempt in range(self.rate_limit_retries + 1):
            try:
                self.stats["calls"] += 1
                return await self._call_once(method, params)
            except RpcError as e:
                if e.is_rate_limit:
                    self.stats["rate_limited"] += 1
                if not e.is_rate_limit or attempt == self.rate_limit_retries:
                    raise
                await asyncio.sleep(delay * (1 + random.random()))
                delay = min(delay * 2, 8.0)
        raise AssertionError("unreachable")

    async def _call_once(self, method: str, params: list | None) -> Any:
        await self._ensure()
        rid = next(self._ids)
        fut = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        payload = json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params or []})
        try:
            try:
                await self._ws.send(payload)
            except Exception as e:  # noqa: BLE001
                raise ConnectionError(f"send failed: {e}") from e
            return await asyncio.wait_for(fut, self.request_timeout)
        finally:
            self._pending.pop(rid, None)

    async def subscribe(self, kind: str, *params: Any) -> AsyncIterator[Any]:
        sub_id = await self.call("eth_subscribe", [kind, *params])
        q: asyncio.Queue = asyncio.Queue()
        for item in self._early.pop(sub_id, []):
            q.put_nowait(item)
        self._subs[sub_id] = q
        try:
            while True:
                item = await q.get()
                if isinstance(item, _Closed):
                    raise item.exc
                yield item
        finally:
            if self._subs.pop(sub_id, None) is not None and self._ws is not None:
                try:
                    await asyncio.wait_for(self._call_once("eth_unsubscribe", [sub_id]), 2.0)
                except BaseException:  # noqa: BLE001 - best effort, also while being cancelled
                    pass
