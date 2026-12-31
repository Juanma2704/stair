"""One call's rows as Arrow, pandas or polars (D7). pyarrow, pandas and polars load on use (G2)."""

from __future__ import annotations

import importlib
import json
from collections import Counter
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from .errors import TruncatedResultError

if TYPE_CHECKING:
    import pandas
    import polars
    import pyarrow

# Describe `ColumnType` names, Postgres statement `type_name`s and Lake (Arrow) statement
# `type_name`s, as a pyarrow type factory and its arguments. Any other name becomes a string column.
_ARROW_TYPES: dict[str, tuple[str, ...]] = {
    "int2": ("int16",),
    "Int16": ("int16",),
    "integer": ("int32",),
    "int4": ("int32",),
    "Int32": ("int32",),
    "bigint": ("int64",),
    "int8": ("int64",),
    "Int64": ("int64",),
    "float4": ("float32",),
    "Float32": ("float32",),
    "double precision": ("float64",),
    "float8": ("float64",),
    "Float64": ("float64",),
    "boolean": ("bool_",),
    "bool": ("bool_",),
    "Boolean": ("bool_",),
    "date": ("date32",),
    "Date32": ("date32",),
    "timestamp": ("timestamp", "us"),
    "timestamptz": ("timestamp", "us", "UTC"),
}


def _load(module: str, extra: str) -> Any:
    try:
        return importlib.import_module(module)
    except ImportError as error:
        raise ImportError(f"{module} is not installed; install stair-sdk[{extra}]") from error


def _column(pa: Any, type_name: str, values: list[Any]) -> pyarrow.Array:
    spec = _ARROW_TYPES.get(type_name)
    if spec is None:
        texts = [
            value if value is None or isinstance(value, str) else json.dumps(value)
            for value in values
        ]
        return pa.array(texts, pa.string())
    factory, *arguments = spec
    arrow_type = getattr(pa, factory)(*arguments)
    if pa.types.is_floating(arrow_type):
        # Postgres sends NaN and Infinity as JSON strings.
        values = [float(value) if isinstance(value, str) else value for value in values]
    if pa.types.is_temporal(arrow_type):
        return pa.array(values, pa.string()).cast(arrow_type)
    return pa.array(values, arrow_type)


def to_arrow(
    columns: Sequence[tuple[str, str]],
    values_by_column: Sequence[list[Any]],
    incomplete: bool,
    allow_truncated: bool,
) -> pyarrow.Table:
    """`columns` are `(name, type name)`; `incomplete` is `has_more` or `truncated`."""
    if incomplete and not allow_truncated:
        raise TruncatedResultError(
            "The result is one page, not the whole result; pass allow_truncated=True to convert.",
            code="invalid_request",
        )
    pa = _load("pyarrow", "arrow")
    arrays = [
        _column(pa, type_name, values) for (_, type_name), values in zip(columns, values_by_column)
    ]
    return pa.Table.from_arrays(arrays, names=[name for name, _ in columns])


def _frame_names(names: list[str]) -> list[str]:
    seen: Counter[str] = Counter()
    frame_names = []
    for name in names:
        seen[name] += 1
        frame_names.append(name if seen[name] == 1 else f"{name}_{seen[name]}")
    return frame_names


def to_pandas(table: pyarrow.Table) -> pandas.DataFrame:
    _load("pandas", "pandas")
    return table.rename_columns(_frame_names(table.column_names)).to_pandas()


def to_polars(table: pyarrow.Table) -> polars.DataFrame:
    pl = _load("polars", "polars")
    return pl.from_arrow(table.rename_columns(_frame_names(table.column_names)))
