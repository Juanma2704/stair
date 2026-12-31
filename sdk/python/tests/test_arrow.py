"""Results as Arrow, pandas and polars (V36): truncation, repeated names, types, no pyarrow."""

import datetime
import subprocess
import sys

import httpx
import pyarrow as pa
import pytest
from conftest import API, BASE, ORG, TOKEN, reply

from stair_sdk import Client, Column, ReadResult, StatementResult, TruncatedResultError

CONVERSIONS = ("to_arrow", "to_pandas", "to_polars")


def statement(columns, rows, truncated=False):
    return StatementResult(
        [Column(name, type_name, position) for position, (name, type_name) in enumerate(columns)],
        rows,
        truncated,
        [],
    )


@pytest.mark.parametrize("conversion", CONVERSIONS)
def test_a_truncated_statement_or_a_read_with_more_raises_unless_allowed(conversion):
    truncated = statement([("id", "int8")], [[1]], truncated=True)
    page = ReadResult([{"id": 1}], True, 7, [("id", "bigint")])
    for result in (truncated, page):
        with pytest.raises(TruncatedResultError):
            getattr(result, conversion)()
        assert len(getattr(result, conversion)(allow_truncated=True)) == 1


@pytest.mark.parametrize("conversion", CONVERSIONS)
def test_a_whole_result_converts_without_allow_truncated(conversion):
    assert len(getattr(statement([("id", "int8")], [[1], [2]]), conversion)()) == 2
    assert len(getattr(ReadResult([{"id": 1}], False, 7, [("id", "bigint")]), conversion)()) == 1


def test_a_read_with_a_link_raises_and_fetches_no_further_page(canned):
    canned.add("GET", f"{API}/tables/orders", reply(200, [{"id": 1, "name": "a"}], [
        ("Link", f'<{API}/tables/orders?limit=1&offset=1>; rel="next"'),
    ]))
    with Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned)) as client:
        result = client.table("orders").select("id,name").limit(1).execute()
        with pytest.raises(TruncatedResultError):
            result.to_arrow()
        table = result.to_arrow(allow_truncated=True)
    assert table.to_pylist() == [{"id": 1, "name": "a"}]
    assert len(canned.sent("GET", f"{API}/tables/orders")) == 1


def test_a_repeated_column_is_renamed_in_frames_and_kept_in_arrow():
    columns = [("a", "int4"), ("b", "text"), ("a", "int4"), ("a", "int4")]
    result = statement(columns, [[1, "x", 2, 3]])
    assert result.to_arrow().column_names == ["a", "b", "a", "a"]
    assert list(result.to_pandas().columns) == ["a", "b", "a_2", "a_3"]
    frame = result.to_polars()
    assert frame.columns == ["a", "b", "a_2", "a_3"]
    assert frame.row(0) == (1, "x", 2, 3)


def test_an_unknown_type_becomes_a_string_column():
    result = statement(
        [("doc", "jsonb"), ("amount", "numeric"), ("note", "made_up")],
        [[{"k": [1, 2]}, 1.5, "plain"], [None, None, None]],
    )
    table = result.to_arrow()
    assert table.schema.types == [pa.string(), pa.string(), pa.string()]
    assert table.to_pylist() == [
        {"doc": '{"k": [1, 2]}', "amount": "1.5", "note": "plain"},
        {"doc": None, "amount": None, "note": None},
    ]


def test_describe_and_statement_type_names_map_to_arrow_types():
    read = ReadResult(
        [{"id": 1, "score": 0.5, "ok": True, "at": "2026-12-16T10:00:00.5",
          "seen": "2026-12-16T10:00:00+02:00"}],
        False,
        7,
        [("id", "bigint"), ("score", "double precision"), ("ok", "boolean"), ("at", "timestamp"),
         ("seen", "timestamptz"), ("missing", "integer")],
    )
    table = read.to_arrow()
    assert table.schema.types == [pa.int64(), pa.float64(), pa.bool_(), pa.timestamp("us"),
                                  pa.timestamp("us", tz="UTC"), pa.int32()]
    row = table.to_pylist()[0]
    assert row["at"] == datetime.datetime(2026, 12, 16, 10, 0, 0, 500000)
    assert row["seen"] == datetime.datetime(2026, 12, 16, 8, 0, tzinfo=datetime.timezone.utc)
    assert row["missing"] is None

    lake = statement([("n", "Int64"), ("x", "Float64"), ("d", "Date32"), ("f", "float8")],
                     [[1, 2.0, "2026-12-16", "NaN"]])
    assert lake.to_arrow().schema.types == [pa.int64(), pa.float64(), pa.date32(), pa.float64()]


def test_frames_without_pandas_or_polars_name_their_extra(monkeypatch):
    monkeypatch.setitem(sys.modules, "pandas", None)
    monkeypatch.setitem(sys.modules, "polars", None)
    result = statement([("id", "int8")], [[1]])
    with pytest.raises(ImportError, match=r"stair-sdk\[pandas\]"):
        result.to_pandas()
    with pytest.raises(ImportError, match=r"stair-sdk\[polars\]"):
        result.to_polars()


def test_without_pyarrow_the_package_imports_and_to_arrow_names_the_extra():
    script = """
import sys
sys.modules["pyarrow"] = None
import stair_sdk
assert "pyarrow" not in {name for name, module in sys.modules.items() if module is not None}
result = stair_sdk.ReadResult([{"id": 1}], False, None, [("id", "bigint")])
try:
    result.to_arrow()
except ImportError as error:
    print(error)
"""
    finished = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=True
    )
    assert "stair-sdk[arrow]" in finished.stdout
