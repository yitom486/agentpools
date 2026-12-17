"""Async Python API for ACP, Codex app-server, and Pi RPC agent pools."""

from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterator, Mapping, Optional, Union

from ._native import NativeAgentPool as _NativeAgentPool
from ._native import NativeSessionLease as _NativeSessionLease


def _encode_prompt(prompt: Union[str, Mapping[str, Any]]) -> str:
    if isinstance(prompt, str):
        value = {"content": [{"type": "text", "text": prompt}]}
    elif isinstance(prompt, Mapping) and isinstance(prompt.get("content"), list):
        value = dict(prompt)
    else:
        raise TypeError("prompt must be a string or a prompt with a content list")
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


class SessionLease:
    """Exclusive agent session until ``finish`` or context exit."""

    def __init__(self, native: _NativeSessionLease) -> None:
        self._native: Optional[_NativeSessionLease] = native
        self.agent_index = native.agent_index
        self._lock = asyncio.Lock()
        self._finishing = False

    async def ask(self, prompt: Union[str, Mapping[str, Any]]) -> dict[str, Any]:
        if self._finishing or self._native is None:
            raise RuntimeError("session lease is finished")
        async with self._lock:
            native = self._native
            if self._finishing or native is None:
                raise RuntimeError("session lease is finished")
            encoded = _encode_prompt(prompt)
            try:
                response_json = await asyncio.to_thread(native.ask, encoded)
            except asyncio.CancelledError:
                native.cancel()
                raise
            return json.loads(response_json)

    async def stream(
        self, prompt: Union[str, Mapping[str, Any]]
    ) -> AsyncIterator[dict[str, Any]]:
        if self._finishing or self._native is None:
            raise RuntimeError("session lease is finished")
        async with self._lock:
            native = self._native
            if self._finishing or native is None:
                raise RuntimeError("session lease is finished")
            encoded = _encode_prompt(prompt)
            native_stream = native.open_stream()
            ask_task = asyncio.create_task(
                asyncio.to_thread(native.ask_stream, encoded, native_stream)
            )
            try:
                while True:
                    raw = await asyncio.to_thread(native_stream.next_event_json)
                    if raw is None:
                        break
                    yield json.loads(raw)
                await ask_task
            except asyncio.CancelledError:
                native_stream.close()
                raise
            finally:
                native_stream.close()
                if not ask_task.done():
                    try:
                        await ask_task
                    except BaseException:
                        pass

    def cancel(self) -> None:
        if self._native is not None:
            self._native.cancel()

    def drain_events(self) -> list[dict[str, Any]]:
        if self._native is None:
            return []
        return json.loads(self._native.drain_events_json())

    async def reset(self) -> None:
        if self._finishing or self._native is None:
            raise RuntimeError("session lease is finished")
        async with self._lock:
            native = self._native
            if self._finishing or native is None:
                raise RuntimeError("session lease is finished")
            await asyncio.to_thread(native.reset)

    async def finish(self, *, reset: bool = False) -> None:
        self._finishing = True
        async with self._lock:
            native = self._native
            if native is not None:
                self._native = None
                await asyncio.to_thread(native.finish, reset)

    async def __aenter__(self) -> "SessionLease":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        await self.finish()


class AgentPool:
    """Bounded worker pool with persistent, exclusive agent sessions."""

    def __init__(self, options: Mapping[str, Any]) -> None:
        if not isinstance(options, Mapping):
            raise TypeError("pool options must be a mapping")
        encoded = json.dumps(dict(options), ensure_ascii=False, separators=(",", ":"))
        self._native = _NativeAgentPool(encoded)

    async def acquire(self, agent_index: Optional[int] = None, *, fresh: bool = False) -> SessionLease:
        pending = self._native.request_lease(agent_index, fresh=True) if fresh else self._native.request_lease(agent_index)
        try:
            native = await asyncio.to_thread(pending.wait)
        except asyncio.CancelledError:
            pending.cancel()
            raise
        return SessionLease(native)

    def status(self) -> dict[str, Any]:
        return json.loads(self._native.status_json())

    async def close(self, *, drain: bool = True, force: bool = False) -> dict[str, Any]:
        encoded = await asyncio.to_thread(self._native.close, drain, force)
        return json.loads(encoded)

    async def __aenter__(self) -> "AgentPool":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        await self.close(drain=exc_type is None)


__all__ = ["AgentPool", "SessionLease"]
