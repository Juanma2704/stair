"""The drivers: the only code that sends (PD9, PD10, PD12, PD20). Each runs one core
`Operation` to its end over httpx and raises the mapped error on `Fail`."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import httpx

from . import _core
from .errors import from_failure
from .interceptors import Interceptor, ReplyView, RequestHeaders, RequestView

_AUTHORIZATION = "authorization"
# PD9: nothing left the host.
_NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout)


class _Driver:
    def __init__(self, interceptors: Sequence[Interceptor]) -> None:
        self._interceptors = tuple(interceptors)

    def _request(
        self, http: Any, step: Any, operation: str, attempt: int, payload: bytes | None
    ) -> tuple[httpx.Request, RequestView]:
        """Runs `on_request` on a masked view, then builds the request it allows."""
        signed = not any(name.lower() == _AUTHORIZATION for name, _ in step.headers)
        view = RequestView(
            operation=operation,
            attempt=attempt,
            signed=signed,
            method=step.method,
            url=step.url,
            headers=RequestHeaders(step.masked_headers, read_only=signed),
        )
        for interceptor in self._interceptors:
            on_request = getattr(interceptor, "on_request", None)
            if on_request is not None:
                on_request(view)
        view.headers._read_only = True
        # The real token from the core, then every other header as the interceptors left it.
        headers = [(name, value) for name, value in step.headers if name.lower() == _AUTHORIZATION]
        headers += [
            (name, value) for name, value in view.headers.items() if name.lower() != _AUTHORIZATION
        ]
        content = payload if step.payload else step.body
        return http.build_request(step.method, step.url, headers=headers, content=content), view

    def _reply(
        self, operation: Any, step: Any, view: RequestView, response: httpx.Response
    ) -> tuple[Any, bytes | None]:
        """Runs `on_reply`, then hands the reply to the core; a kept body stays here."""
        reply = ReplyView(status=response.status_code, headers=httpx.Headers(response.headers))
        for interceptor in self._interceptors:
            on_reply = getattr(interceptor, "on_reply", None)
            if on_reply is not None:
                on_reply(view, reply)
        kept = response.content if step.keep_body else None
        body = b"" if step.keep_body else response.content
        return operation.reply(response.status_code, response.headers.multi_items(), body), kept


class SyncDriver(_Driver):
    def __init__(
        self,
        http: httpx.Client,
        interceptors: Sequence[Interceptor] = (),
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(interceptors)
        self._http = http
        self._sleep = sleep

    def run(
        self, operation: Any, name: str, payload: bytes | None = None
    ) -> tuple[Any, bytes | None]:
        """`operation` to its `Done` and the kept reply bytes; `payload`: the upload bytes."""
        step = operation.begin()
        attempt = 0
        kept = None
        while isinstance(step, _core.Send):
            if step.delay_ms:
                self._sleep(step.delay_ms / 1000)
            attempt += 1
            request, view = self._request(self._http, step, name, attempt, payload)
            try:
                response = self._http.send(request)
            except _NOT_SENT:
                step = operation.fault(False)
                continue
            except httpx.TransportError:
                step = operation.fault(True)
                continue
            step, kept = self._reply(operation, step, view, response)
        if isinstance(step, _core.Fail):
            raise from_failure(step.failure)
        return step, kept


class AsyncDriver(_Driver):
    def __init__(
        self,
        http: httpx.AsyncClient,
        interceptors: Sequence[Interceptor] = (),
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        super().__init__(interceptors)
        self._http = http
        self._sleep = sleep

    async def run(
        self, operation: Any, name: str, payload: bytes | None = None
    ) -> tuple[Any, bytes | None]:
        """`operation` to its `Done` and the kept reply bytes; `payload`: the upload bytes."""
        step = operation.begin()
        attempt = 0
        kept = None
        while isinstance(step, _core.Send):
            if step.delay_ms:
                await self._sleep(step.delay_ms / 1000)
            attempt += 1
            request, view = self._request(self._http, step, name, attempt, payload)
            try:
                response = await self._http.send(request)
            except _NOT_SENT:
                step = operation.fault(False)
                continue
            except httpx.TransportError:
                step = operation.fault(True)
                continue
            step, kept = self._reply(operation, step, view, response)
        if isinstance(step, _core.Fail):
            raise from_failure(step.failure)
        return step, kept
