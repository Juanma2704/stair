"""`Client` and `AsyncClient` (D3, D6): connect, handles, statements, `whoami`."""

from __future__ import annotations

import datetime
import os
from collections.abc import Mapping, Sequence
from typing import Any

import httpx

from . import _core
from ._driver import AsyncDriver, SyncDriver
from ._query import AsyncFunction, AsyncTable, Function, Table
from ._results import Param, ServerInfo, StatementResult, TableSummary, Whoami
from .errors import InvalidRequestError, from_failure
from .files import AsyncFiles, Files
from .interceptors import Interceptor

ParamValue = Param | bool | int | float | str | datetime.datetime | datetime.date

_INT_MIN = -(2**63)
_INT_MAX = 2**63 - 1


def _session(url: str | None, token: str | None, org: str | None) -> tuple[Any, str, str]:
    """The core session for the arguments, each falling back to its environment variable;
    a missing value raises before any request (D3)."""
    settings = {}
    for name, given in (("STAIR_URL", url), ("STAIR_TOKEN", token), ("STAIR_ORG", org)):
        value = given if given is not None else os.environ.get(name)
        if not value:
            raise InvalidRequestError(
                f"No {name.removeprefix('STAIR_').lower()} was given and {name} is not set.",
                code="invalid_request",
            )
        settings[name] = value
    try:
        session = _core.Session(
            settings["STAIR_URL"], settings["STAIR_ORG"], settings["STAIR_TOKEN"]
        )
    except ValueError as error:
        raise from_failure(error.failure) from None
    return session, settings["STAIR_URL"], settings["STAIR_ORG"]


def _param(name: str, value: Any) -> Any:
    """A `ParamValue` as a core `Param`, in the program's order: `bool` before `int` and
    `datetime` before `date`, because each is a subclass of the next."""
    if isinstance(value, Param):
        try:
            return _core.Param.typed(name, value.value, value.type)
        except ValueError as error:
            raise InvalidRequestError(str(error), code="invalid_filter") from None
    if isinstance(value, bool):
        return _core.Param.boolean(name, value)
    if isinstance(value, int):
        if not _INT_MIN <= value <= _INT_MAX:
            raise InvalidRequestError(
                f"Parameter {name} does not fit in 64 bits.", code="invalid_filter"
            )
        return _core.Param.integer(name, value)
    if isinstance(value, float):
        return _core.Param.double(name, value)
    if isinstance(value, str):
        return _core.Param.text(name, value)
    if isinstance(value, datetime.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(datetime.timezone.utc)
        return _core.Param.timestamp(
            name,
            value.year,
            value.month,
            value.day,
            value.hour,
            value.minute,
            value.second,
            value.microsecond,
        )
    if isinstance(value, datetime.date):
        return _core.Param.date(name, value.year, value.month, value.day)
    raise InvalidRequestError(
        f"Parameter {name} has type {type(value).__name__}, which a statement cannot take.",
        code="invalid_filter",
    )


def _statement(
    session: Any, sql: str, params: Mapping[str, ParamValue] | None, row_limit: int | None
) -> Any:
    core_params = [_param(name, value) for name, value in (params or {}).items()]
    return session.statement(sql, core_params, row_limit)


class Client:
    """A synchronous client. Build it with `Client.connect`."""

    def __init__(
        self, session: Any, http: httpx.Client, driver: SyncDriver, url: str, org: str
    ) -> None:
        self._session = session
        self._http = http
        self._driver = driver
        self._url = url
        self._org = org
        self.server: ServerInfo | None = None
        self.files = Files(session, driver)

    @classmethod
    def connect(
        cls,
        url: str | None = None,
        token: str | None = None,
        org: str | None = None,
        *,
        interceptors: Sequence[Interceptor] = (),
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
    ) -> Client:
        session, url, org = _session(url, token, org)
        http = httpx.Client(transport=transport, timeout=timeout, follow_redirects=False)
        client = cls(session, http, SyncDriver(http, interceptors), url, org)
        try:
            client.whoami()
        except BaseException:
            http.close()
            raise
        client.server = ServerInfo._from_json(session.server())
        return client

    def table(self, name: str) -> Table[dict[str, Any], dict[str, Any]]:
        return Table(self._session, self._driver, name)

    def function(self, name: str) -> Function[dict[str, Any], Any]:
        return Function(self._session, self._driver, name)

    def statement(
        self,
        sql: str,
        params: Mapping[str, ParamValue] | None = None,
        *,
        row_limit: int | None = None,
    ) -> StatementResult:
        operation = _statement(self._session, sql, params, row_limit)
        done, _ = self._driver.run(operation, "statement")
        return StatementResult._from_done(done)

    def tables(self) -> list[TableSummary]:
        """The tables this token may read."""
        done, _ = self._driver.run(self._session.tables(), "tables")
        return TableSummary._list_from_done(done)

    def whoami(self) -> Whoami:
        done, _ = self._driver.run(self._session.whoami(), "whoami")
        return Whoami._from_done(done)

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"Client(url={self._url!r}, org={self._org!r})"


class AsyncClient:
    """An asynchronous client. Build it with `await AsyncClient.connect(...)`."""

    def __init__(
        self, session: Any, http: httpx.AsyncClient, driver: AsyncDriver, url: str, org: str
    ) -> None:
        self._session = session
        self._http = http
        self._driver = driver
        self._url = url
        self._org = org
        self.server: ServerInfo | None = None
        self.files = AsyncFiles(session, driver)

    @classmethod
    async def connect(
        cls,
        url: str | None = None,
        token: str | None = None,
        org: str | None = None,
        *,
        interceptors: Sequence[Interceptor] = (),
        timeout: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> AsyncClient:
        session, url, org = _session(url, token, org)
        http = httpx.AsyncClient(transport=transport, timeout=timeout, follow_redirects=False)
        client = cls(session, http, AsyncDriver(http, interceptors), url, org)
        try:
            await client.whoami()
        except BaseException:
            await http.aclose()
            raise
        client.server = ServerInfo._from_json(session.server())
        return client

    def table(self, name: str) -> AsyncTable[dict[str, Any], dict[str, Any]]:
        return AsyncTable(self._session, self._driver, name)

    def function(self, name: str) -> AsyncFunction[dict[str, Any], Any]:
        return AsyncFunction(self._session, self._driver, name)

    async def statement(
        self,
        sql: str,
        params: Mapping[str, ParamValue] | None = None,
        *,
        row_limit: int | None = None,
    ) -> StatementResult:
        operation = _statement(self._session, sql, params, row_limit)
        done, _ = await self._driver.run(operation, "statement")
        return StatementResult._from_done(done)

    async def tables(self) -> list[TableSummary]:
        """The tables this token may read."""
        done, _ = await self._driver.run(self._session.tables(), "tables")
        return TableSummary._list_from_done(done)

    async def whoami(self) -> Whoami:
        done, _ = await self._driver.run(self._session.whoami(), "whoami")
        return Whoami._from_done(done)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return f"AsyncClient(url={self._url!r}, org={self._org!r})"
