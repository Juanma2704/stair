"""Builders: filters, order, paging, writes, functions (PD12)."""

import asyncio
import datetime
import json

import httpx
import pytest
from conftest import API, BASE, ORG, TOKEN, reply, error

from stair_sdk import AsyncClient, Client, InvalidRequestError, NotFoundError

TABLE = f"{API}/tables/orders"


def connect(canned):
    return Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))


def query(canned):
    return canned.sent("GET", TABLE)[-1].url.query.decode()


def test_read_methods_encode_each_filter_order_and_page(canned):
    canned.add("GET", TABLE, reply(200, []))
    read = (
        connect(canned)
        .table("orders")
        .select("id,name")
        .eq("id", 1)
        .neq("id", 2)
        .gt("id", 3)
        .gte("id", 4)
        .lt("id", 5)
        .lte("id", 6)
        .like("name", "a*")
        .ilike("name", "b*")
        .in_("id", [7, 8])
        .is_("name", None)
        .order("id", desc=True, nulls="last")
        .order("name")
        .limit(10)
        .offset(20)
    )
    result = read.execute()
    assert result.rows == []
    assert query(canned) == (
        "select=id%2Cname&id=eq.1&id=neq.2&id=gt.3&id=gte.4&id=lt.5&id=lte.6"
        "&name=like.a%2A&name=ilike.b%2A&id=in.%287%2C8%29&name=is.null"
        "&order=id.desc.nullslast%2Cname&limit=10&offset=20"
    )


def test_each_builder_method_returns_a_new_read(canned):
    canned.add("GET", TABLE, reply(200, []))
    base = connect(canned).table("orders").select()
    filtered = base.eq("id", 1)
    assert filtered is not base
    base.execute()
    assert query(canned) == ""
    filtered.execute()
    assert query(canned) == "id=eq.1"


def test_a_filter_value_that_is_not_json_raises_before_sending(canned):
    table = connect(canned).table("orders")
    with pytest.raises(InvalidRequestError):
        table.select().eq("id", object())
    with pytest.raises(InvalidRequestError):
        table.select().eq("id", float("nan"))


def test_insert_and_upsert_send_the_rows(canned):
    canned.add("POST", TABLE, reply(201))
    table = connect(canned).table("orders")
    assert table.insert([{"id": 1}]).execute() is None
    assert table.upsert([{"id": 2}], on_conflict=["id"]).execute() is None
    insert, upsert = canned.sent("POST", TABLE)
    assert json.loads(insert.content) == [{"id": 1}]
    assert json.loads(upsert.content) == [{"id": 2}]
    assert upsert.url.params["on_conflict"] == "id"
    assert "merge-duplicates" in upsert.headers["prefer"]


def test_update_and_delete_send_their_filter(canned):
    canned.add("PATCH", TABLE, reply(204)).add("DELETE", TABLE, reply(204))
    table = connect(canned).table("orders")
    assert table.update({"name": "b"}).eq("id", 1).execute() is None
    assert table.delete().in_("id", [1, 2]).execute() is None
    (update,) = canned.sent("PATCH", TABLE)
    assert update.url.query.decode() == "id=eq.1"
    assert json.loads(update.content) == {"name": "b"}
    assert canned.sent("DELETE", TABLE)[0].url.params["id"] == "in.(1,2)"


def test_update_and_delete_refuse_an_empty_filter_before_sending(canned):
    client = connect(canned)
    with pytest.raises(InvalidRequestError) as raised:
        client.table("orders").update({"name": "b"}).execute()
    assert raised.value.code == "invalid_filter"
    with pytest.raises(InvalidRequestError):
        client.table("orders").delete().execute()

    async def run_async():
        async_client = await AsyncClient.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
        await async_client.table("orders").delete().execute()

    with pytest.raises(InvalidRequestError):
        asyncio.run(run_async())
    assert [request.url.path for request in canned.requests] == [f"{API}/whoami"] * 2


def test_datetime_and_date_values_are_sent_as_iso(canned):
    canned.add("POST", TABLE, reply(201))
    west = datetime.timezone(datetime.timedelta(hours=-3))
    aware = datetime.datetime(2026, 12, 21, 18, 29, 50, 123000, tzinfo=west)
    naive = datetime.datetime(2026, 12, 21, 21, 29, 50)
    day = datetime.date(2026, 12, 21)
    row = {"at": aware, "local": naive, "day": day}
    assert connect(canned).table("orders").insert([row]).execute() is None
    (sent,) = canned.sent("POST", TABLE)
    assert json.loads(sent.content) == [
        {
            "at": "2026-12-21T18:29:50.123000-03:00",
            "local": "2026-12-21T21:29:50",
            "day": "2026-12-21",
        }
    ]


def test_rows_that_are_not_json_raise_before_sending(canned):
    with pytest.raises(InvalidRequestError) as raised:
        connect(canned).table("orders").insert([{"id": object()}])
    assert raised.value.code == "invalid_record"


def test_function_call_returns_rows_or_none(canned):
    canned.add("POST", f"{API}/functions/top", reply(200, [{"id": 1}]))
    canned.add("POST", f"{API}/functions/bump", reply(204))
    client = connect(canned)
    assert client.function("top").call({"n": 3}) == [{"id": 1}]
    assert client.function("bump").call() is None
    top, bump = canned.sent("POST", f"{API}/functions/top")[0], canned.sent("POST", f"{API}/functions/bump")[0]
    assert json.loads(top.content) == {"n": 3}
    assert json.loads(bump.content) == {}
    # One POST per call and no other request, each with its own key (P19.10 CL-2, CL-3).
    assert [r.url.path for r in canned.requests if r.url.path.startswith(f"{API}/functions")] == [
        f"{API}/functions/top",
        f"{API}/functions/bump",
    ]
    assert top.headers["idempotency-key"] != bump.headers["idempotency-key"]


def test_a_function_the_server_does_not_know_is_not_found(canned):
    canned.add("POST", f"{API}/functions/gone", error(404, "PGRST202"))
    with pytest.raises(NotFoundError) as raised:
        connect(canned).function("gone").call()
    assert (raised.value.code, raised.value.status) == ("PGRST202", 404)

