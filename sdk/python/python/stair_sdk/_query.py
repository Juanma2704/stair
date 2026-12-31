"""Table and function handles and their builders (PD12): the state lives once; the sync
classes call `SyncDriver.run`, the async twins await `AsyncDriver.run`."""

from __future__ import annotations

import datetime
import json
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any, Generic, Literal, TypeVar

from . import _core
from ._results import ReadResult, TableDescription
from .errors import InvalidRequestError

RowT = TypeVar("RowT")
InsertT = TypeVar("InsertT")
ArgsT = TypeVar("ArgsT")
ResultT = TypeVar("ResultT")
_Self = TypeVar("_Self", bound="_Filtered")

Scalar = str | int | float | bool | None


def _instant(value: Any) -> str:
    """A `datetime` or `date` as ISO 8601, which every timestamp column takes (D-TS6). An
    aware `datetime` keeps its offset; a naive one has none and is read as written."""
    if isinstance(value, datetime.date):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _json(value: Any, code: str) -> bytes:
    """JSON bytes, or `InvalidRequestError` with `code` before anything is sent."""
    try:
        return json.dumps(value, allow_nan=False, default=_instant).encode()
    except (TypeError, ValueError) as error:
        raise InvalidRequestError(f"The value is not JSON: {error}", code=code) from error


@dataclass(frozen=True)
class _Filtered:
    _session: Any
    _driver: Any
    _table: str
    _filters: tuple[Any, ...] = ()

    def _where(self: _Self, column: str, op: str, value: Any) -> _Self:
        value_json = _json(value, "invalid_filter").decode()
        return replace(self, _filters=(*self._filters, _core.Filter(column, op, value_json)))

    def eq(self: _Self, column: str, value: Scalar) -> _Self:
        return self._where(column, "eq", value)

    def neq(self: _Self, column: str, value: Scalar) -> _Self:
        return self._where(column, "neq", value)

    def gt(self: _Self, column: str, value: Scalar) -> _Self:
        return self._where(column, "gt", value)

    def gte(self: _Self, column: str, value: Scalar) -> _Self:
        return self._where(column, "gte", value)

    def lt(self: _Self, column: str, value: Scalar) -> _Self:
        return self._where(column, "lt", value)

    def lte(self: _Self, column: str, value: Scalar) -> _Self:
        return self._where(column, "lte", value)

    def like(self: _Self, column: str, pattern: str) -> _Self:
        return self._where(column, "like", pattern)

    def ilike(self: _Self, column: str, pattern: str) -> _Self:
        return self._where(column, "ilike", pattern)

    def in_(self: _Self, column: str, values: Sequence[Scalar]) -> _Self:
        return self._where(column, "in", list(values))

    def is_(self: _Self, column: str, value: bool | None) -> _Self:
        return self._where(column, "is", value)


@dataclass(frozen=True)
class _ReadQuery(_Filtered):
    _select: str | None = None
    _order: tuple[Any, ...] = ()
    _limit: int | None = None
    _offset: int | None = None

    def order(
        self: _Self,
        column: str,
        *,
        desc: bool = False,
        nulls: Literal["first", "last"] | None = None,
    ) -> _Self:
        return replace(self, _order=(*self._order, _core.Order(column, desc, nulls)))

    def limit(self: _Self, n: int) -> _Self:
        return replace(self, _limit=n)

    def offset(self: _Self, n: int) -> _Self:
        return replace(self, _offset=n)

    def _operation(self) -> Any:
        return self._session.read(
            self._table,
            self._select,
            list(self._filters),
            list(self._order),
            self._limit,
            self._offset,
        )


class Read(_ReadQuery, Generic[RowT]):
    """Each method returns a new `Read`."""

    def execute(self) -> ReadResult[RowT]:
        done, _ = self._driver.run(self._operation(), "read")
        return ReadResult._from_done(done)


class AsyncRead(_ReadQuery, Generic[RowT]):
    async def execute(self) -> ReadResult[RowT]:
        done, _ = await self._driver.run(self._operation(), "read")
        return ReadResult._from_done(done)


@dataclass(frozen=True)
class _FilteredWriteQuery(_Filtered):
    _set: bytes | None = None  # None: delete

    def _operation(self) -> tuple[Any, str]:
        if not self._filters:
            raise InvalidRequestError(
                "An update or delete needs at least one filter.", code="invalid_filter"
            )
        filters = list(self._filters)
        if self._set is None:
            return self._session.delete(self._table, filters), "delete"
        return self._session.update(self._table, filters, self._set), "update"


class FilteredWrite(_FilteredWriteQuery):
    def execute(self) -> None:
        self._driver.run(*self._operation())


class AsyncFilteredWrite(_FilteredWriteQuery):
    async def execute(self) -> None:
        await self._driver.run(*self._operation())


@dataclass(frozen=True)
class _WriteQuery:
    _session: Any
    _driver: Any
    _table: str
    _rows: bytes
    _upsert: bool
    _on_conflict: list[str] | None

    def _operation(self) -> tuple[Any, str]:
        if self._upsert:
            return self._session.upsert(self._table, self._rows, self._on_conflict), "upsert"
        return self._session.insert(self._table, self._rows), "insert"


class Write(_WriteQuery):
    def execute(self) -> None:
        self._driver.run(*self._operation())


class AsyncWrite(_WriteQuery):
    async def execute(self) -> None:
        await self._driver.run(*self._operation())


def _select(columns: str) -> str | None:
    # `*` is every column, as no `select` at all.
    return None if columns.strip() == "*" else columns


def _on_conflict(columns: Sequence[str] | None) -> list[str] | None:
    return None if columns is None else list(columns)


class Table(Generic[RowT, InsertT]):
    def __init__(self, session: Any, driver: Any, name: str) -> None:
        self._session = session
        self._driver = driver
        self._name = name

    def describe(self) -> TableDescription:
        """The table's columns, key and allowed operations, from the server."""
        done, _ = self._driver.run(self._session.describe_table(self._name), "describe")
        return TableDescription._from_done(done)

    def select(self, columns: str = "*") -> Read[RowT]:
        return Read(self._session, self._driver, self._name, _select=_select(columns))

    def insert(self, rows: Sequence[InsertT]) -> Write:
        rows_json = _json(list(rows), "invalid_record")
        return Write(self._session, self._driver, self._name, rows_json, False, None)

    def upsert(self, rows: Sequence[InsertT], *, on_conflict: Sequence[str] | None = None) -> Write:
        rows_json = _json(list(rows), "invalid_record")
        conflict = _on_conflict(on_conflict)
        return Write(self._session, self._driver, self._name, rows_json, True, conflict)

    def update(self, values: InsertT) -> FilteredWrite:
        set_json = _json(values, "invalid_record")
        return FilteredWrite(self._session, self._driver, self._name, _set=set_json)

    def delete(self) -> FilteredWrite:
        return FilteredWrite(self._session, self._driver, self._name)


class AsyncTable(Generic[RowT, InsertT]):
    def __init__(self, session: Any, driver: Any, name: str) -> None:
        self._session = session
        self._driver = driver
        self._name = name

    async def describe(self) -> TableDescription:
        """The table's columns, key and allowed operations, from the server."""
        done, _ = await self._driver.run(self._session.describe_table(self._name), "describe")
        return TableDescription._from_done(done)

    def select(self, columns: str = "*") -> AsyncRead[RowT]:
        return AsyncRead(self._session, self._driver, self._name, _select=_select(columns))

    def insert(self, rows: Sequence[InsertT]) -> AsyncWrite:
        rows_json = _json(list(rows), "invalid_record")
        return AsyncWrite(self._session, self._driver, self._name, rows_json, False, None)

    def upsert(
        self, rows: Sequence[InsertT], *, on_conflict: Sequence[str] | None = None
    ) -> AsyncWrite:
        rows_json = _json(list(rows), "invalid_record")
        conflict = _on_conflict(on_conflict)
        return AsyncWrite(self._session, self._driver, self._name, rows_json, True, conflict)

    def update(self, values: InsertT) -> AsyncFilteredWrite:
        set_json = _json(values, "invalid_record")
        return AsyncFilteredWrite(self._session, self._driver, self._name, _set=set_json)

    def delete(self) -> AsyncFilteredWrite:
        return AsyncFilteredWrite(self._session, self._driver, self._name)


def _function_result(done: Any) -> Any:
    # A list of row dicts, a scalar, or None for a `void` function.
    return None if done.body is None else json.loads(done.body)


class Function(Generic[ArgsT, ResultT]):
    def __init__(self, session: Any, driver: Any, name: str) -> None:
        self._session = session
        self._driver = driver
        self._name = name

    def call(self, args: ArgsT | None = None) -> ResultT:
        args_json = _json({} if args is None else args, "invalid_record")
        done, _ = self._driver.run(self._session.call_function(self._name, args_json), "function")
        return _function_result(done)


class AsyncFunction(Generic[ArgsT, ResultT]):
    def __init__(self, session: Any, driver: Any, name: str) -> None:
        self._session = session
        self._driver = driver
        self._name = name

    async def call(self, args: ArgsT | None = None) -> ResultT:
        args_json = _json({} if args is None else args, "invalid_record")
        operation = self._session.call_function(self._name, args_json)
        done, _ = await self._driver.run(operation, "function")
        return _function_result(done)
