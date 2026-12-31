"""Interceptors (PD10): synchronous hooks run for each HTTP attempt, token masked."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, MutableMapping
from dataclasses import dataclass
from typing import Protocol

import httpx

from .errors import InvalidRequestError

_AUTHORIZATION = "authorization"


class RequestHeaders(MutableMapping[str, str]):
    """The headers of one attempt, names case-insensitive. `Authorization` shows as
    `Bearer ***` and cannot change; a signed-URL request's headers cannot change at all."""

    def __init__(self, items: Iterable[tuple[str, str]], *, read_only: bool) -> None:
        self._items = dict(items)
        self._read_only = read_only

    def _key(self, name: str) -> str:
        return next((key for key in self._items if key.lower() == name.lower()), name)

    def _check_change(self, name: str) -> None:
        if self._read_only:
            raise InvalidRequestError(
                "The headers of this request are read-only.", code="invalid_request"
            )
        if name.lower() == _AUTHORIZATION:
            raise InvalidRequestError(
                "An interceptor cannot set Authorization.", code="invalid_request"
            )

    def __getitem__(self, name: str) -> str:
        return self._items[self._key(name)]

    def __setitem__(self, name: str, value: str) -> None:
        self._check_change(name)
        self._items.pop(self._key(name), None)
        self._items[name] = value

    def __delitem__(self, name: str) -> None:
        self._check_change(name)
        del self._items[self._key(name)]

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __repr__(self) -> str:
        return f"RequestHeaders({self._items!r})"


@dataclass(frozen=True)
class RequestView:
    """One attempt. `operation` names the SDK call, `attempt` counts its requests from 1,
    `signed` marks a request to a signed object-store URL."""

    operation: str
    attempt: int
    signed: bool
    method: str
    url: str
    headers: RequestHeaders


@dataclass(frozen=True)
class ReplyView:
    status: int
    headers: httpx.Headers


class Interceptor(Protocol):
    """Both methods are optional."""

    def on_request(self, request: RequestView) -> None: ...

    def on_reply(self, request: RequestView, reply: ReplyView) -> None: ...
