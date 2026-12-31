"""What calls return: read and statement results, `whoami`, the server's facts, `Param`."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar

from . import _arrow

if TYPE_CHECKING:
    import pandas
    import polars
    import pyarrow

RowT = TypeVar("RowT")


@dataclass(frozen=True)
class ReadResult(Generic[RowT]):
    """One page. `columns` holds each selected column's name and described type."""

    rows: list[RowT]
    has_more: bool
    schema_revision: int | None
    columns: list[tuple[str, str]]

    @classmethod
    def _from_done(cls, done: Any) -> ReadResult[Any]:
        columns = [(name, type_name) for name, type_name in json.loads(done.columns)]
        return cls(json.loads(done.rows), done.has_more, done.schema_revision, columns)

    def to_arrow(self, *, allow_truncated: bool = False) -> pyarrow.Table:
        values_by_column = [[row.get(name) for row in self.rows] for name, _ in self.columns]
        return _arrow.to_arrow(self.columns, values_by_column, self.has_more, allow_truncated)

    def to_pandas(self, *, allow_truncated: bool = False) -> pandas.DataFrame:
        return _arrow.to_pandas(self.to_arrow(allow_truncated=allow_truncated))

    def to_polars(self, *, allow_truncated: bool = False) -> polars.DataFrame:
        return _arrow.to_polars(self.to_arrow(allow_truncated=allow_truncated))


@dataclass(frozen=True)
class Column:
    name: str
    type_name: str
    position: int


@dataclass(frozen=True)
class Source:
    table: str
    engine: str
    schema_revision: int
    mirror_position: str | None


@dataclass(frozen=True)
class StatementResult:
    columns: list[Column]
    rows: list[list[Any]]
    truncated: bool
    sources: list[Source]

    @classmethod
    def _from_done(cls, done: Any) -> StatementResult:
        columns = [
            Column(item["name"], item["type_name"], item["position"])
            for item in json.loads(done.columns)
        ]
        sources = [
            Source(item["table"], item["engine"], item["schema_revision"], item["mirror_position"])
            for item in json.loads(done.sources)
        ]
        return cls(columns, json.loads(done.rows), done.truncated, sources)

    def to_arrow(self, *, allow_truncated: bool = False) -> pyarrow.Table:
        names_and_types = [(column.name, column.type_name) for column in self.columns]
        values_by_column = [[row[column.position] for row in self.rows] for column in self.columns]
        return _arrow.to_arrow(names_and_types, values_by_column, self.truncated, allow_truncated)

    def to_pandas(self, *, allow_truncated: bool = False) -> pandas.DataFrame:
        return _arrow.to_pandas(self.to_arrow(allow_truncated=allow_truncated))

    def to_polars(self, *, allow_truncated: bool = False) -> polars.DataFrame:
        return _arrow.to_polars(self.to_arrow(allow_truncated=allow_truncated))


@dataclass(frozen=True)
class Limits:
    max_rows: int
    max_body_rows: int
    max_body_bytes: int
    max_in_list: int


@dataclass(frozen=True)
class ServerInfo:
    version: str
    features: frozenset[str]
    limits: Limits

    @classmethod
    def _from_json(cls, text: str | None) -> ServerInfo | None:
        if text is None:
            return None
        facts = json.loads(text)
        limits = facts["limits"]
        return cls(
            facts["version"],
            frozenset(facts["features"]),
            Limits(
                limits["max_rows"],
                limits["max_body_rows"],
                limits["max_body_bytes"],
                limits["max_in_list"],
            ),
        )


@dataclass(frozen=True)
class Whoami:
    """`raw` is the whole `whoami` body."""

    principal: str
    superadmin: bool
    role: str | None
    raw: dict[str, Any]

    @classmethod
    def _from_done(cls, done: Any) -> Whoami:
        raw = json.loads(done.body)
        return cls(raw["principal"], raw["superadmin"], raw.get("role"), raw)


@dataclass(frozen=True)
class TableSummary:
    """One row of `client.tables()`."""

    name: str
    kind: str
    schema_revision: int
    warnings: list[dict[str, str]]

    @classmethod
    def _list_from_done(cls, done: Any) -> list[TableSummary]:
        return [
            cls(row["name"], row["kind"], row["schema_revision"], row["warnings"])
            for row in json.loads(done.body)
        ]


@dataclass(frozen=True)
class DescribedColumn:
    name: str
    type: str
    nullable: bool
    key: bool
    operators: list[str]


@dataclass(frozen=True)
class TableDescription:
    """`raw` is the whole `describe` body, `operations` and `limits` included."""

    name: str
    kind: str
    schema_revision: int
    key: list[str]
    columns: list[DescribedColumn]
    raw: dict[str, Any]

    @classmethod
    def _from_done(cls, done: Any) -> TableDescription:
        raw = json.loads(done.body)
        columns = [
            DescribedColumn(c["name"], c["type"], c["nullable"], c["key"], c["operators"])
            for c in raw["columns"]
        ]
        return cls(raw["name"], raw["kind"], raw["schema_revision"], raw["key"], columns, raw)


@dataclass(frozen=True)
class Param:
    """A statement parameter sent as written."""

    value: str
    type: Literal["STRING", "BOOLEAN", "INT", "DOUBLE", "DATE", "TIMESTAMP"]
