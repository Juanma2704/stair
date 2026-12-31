"""`Client` and `AsyncClient` over `httpx.MockTransport` (V30, V33, V34)."""

import asyncio
import datetime
import inspect
import json

import httpx
import pytest
from conftest import API, BASE, ORG, TOKEN, WHOAMI, error, reply

from stair_sdk import (
    AsyncClient,
    AsyncRead,
    Client,
    InvalidRequestError,
    NotFoundError,
    Param,
    PermissionDeniedError,
    StairError,
)

ROWS = [{"id": 1, "name": "a"}, {"id": 2, "name": None}]
PAGE_HEADERS = [("Stair-Schema-Revision", "7"), ("Content-Range", "0-1/*")]
STATEMENT_REPLY = {
    "status": {"state": "SUCCEEDED"},
    "manifest": {
        "format": "JSON_ARRAY",
        "schema": {"column_count": 2, "columns": [
            {"name": "id", "type_name": "BIGINT", "position": 0},
            {"name": "name", "type_name": "STRING", "position": 1},
        ]},
        "total_row_count": 1,
        "truncated": True,
        "sources": [{"table": "orders", "engine": "postgres", "schema_revision": 7, "mirror_position": None}],
    },
    "result": {"row_count": 1, "data_array": [[1, "a"]]},
}


def env_clear(monkeypatch):
    for name in ("STAIR_URL", "STAIR_TOKEN", "STAIR_ORG"):
        monkeypatch.delenv(name, raising=False)


def run_both(canned, use):
    """Runs `use(client)` on a sync client, then awaits it on an async client, each over its own
    copy of the canned replies; returns both results."""
    sync = Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    with sync:
        sync_result = use(sync)

    async def run_async():
        async with await AsyncClient.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned)) as client:
            return await use(client)

    return sync_result, asyncio.run(run_async())


def test_sync_and_async_connect_read_the_server_facts(canned):
    sync = Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))

    async def run_async():
        return await AsyncClient.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))

    async_client = asyncio.run(run_async())
    assert sync.server == async_client.server
    assert sync.server.version == "0.1.0"
    assert sync.server.features == frozenset({"files"})
    assert sync.server.limits.max_in_list == 100
    assert len(canned.sent("GET", f"{API}/whoami")) == 2


def test_sync_and_async_read_return_equal_results(canned):
    canned.add("GET", f"{API}/tables/orders", reply(200, ROWS, PAGE_HEADERS))
    sync_result, async_result = run_both(
        canned, lambda client: client.table("orders").select("id,name").eq("id", 1).limit(2).execute()
    )
    assert sync_result == async_result
    assert sync_result.rows == ROWS
    assert sync_result.has_more is False
    assert sync_result.schema_revision == 7
    assert sync_result.columns == [("id", "bigint"), ("name", "varchar")]


def test_sync_and_async_statement_return_equal_results(canned):
    canned.add("POST", f"{API}/statements", reply(200, STATEMENT_REPLY))
    sync_result, async_result = run_both(canned, lambda client: client.statement("SELECT 1", row_limit=5))
    assert sync_result == async_result
    assert sync_result.rows == [[1, "a"]]
    assert sync_result.truncated is True
    assert [column.type_name for column in sync_result.columns] == ["BIGINT", "STRING"]
    assert sync_result.sources[0].engine == "postgres"
    sent = json.loads(canned.sent("POST", f"{API}/statements")[0].content)
    assert sent == {"statement": "SELECT 1", "row_limit": 5}


def test_sync_and_async_whoami_and_function_return_equal_results(canned):
    canned.add("POST", f"{API}/functions/top", reply(200, 42))

    sync_who, async_who = run_both(canned, lambda client: client.whoami())
    assert sync_who == async_who
    assert (sync_who.principal, sync_who.superadmin, sync_who.role) == ("user:svc", False, "admin")
    assert sync_who.raw == WHOAMI

    sync_result, async_result = run_both(canned, lambda client: client.function("top").call())
    assert sync_result == async_result == 42


def test_async_read_execute_is_a_coroutine():
    assert inspect.iscoroutinefunction(AsyncRead.execute)


def test_connect_reads_the_environment(monkeypatch, canned):
    monkeypatch.setenv("STAIR_URL", BASE)
    monkeypatch.setenv("STAIR_TOKEN", TOKEN)
    monkeypatch.setenv("STAIR_ORG", ORG)
    client = Client.connect(transport=httpx.MockTransport(canned))
    request = canned.requests[0]
    assert str(request.url) == f"{BASE}{API}/whoami"
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    client.close()


@pytest.mark.parametrize("missing", ["STAIR_URL", "STAIR_TOKEN", "STAIR_ORG"])
def test_connect_with_a_missing_value_raises_before_any_request(monkeypatch, canned, missing):
    env_clear(monkeypatch)
    values = {"STAIR_URL": BASE, "STAIR_TOKEN": TOKEN, "STAIR_ORG": ORG}
    for name, value in values.items():
        if name != missing:
            monkeypatch.setenv(name, value)
    with pytest.raises(InvalidRequestError) as raised:
        Client.connect(transport=httpx.MockTransport(canned))
    assert missing in str(raised.value)
    with pytest.raises(InvalidRequestError):
        asyncio.run(AsyncClient.connect(transport=httpx.MockTransport(canned)))
    assert canned.requests == []


def test_connect_refuses_a_bad_url_before_any_request(canned):
    with pytest.raises(InvalidRequestError):
        Client.connect("ftp://stair.test", TOKEN, ORG, transport=httpx.MockTransport(canned))
    assert canned.requests == []


def test_repr_holds_no_token(canned):
    client = Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    assert TOKEN not in repr(client)
    assert TOKEN not in repr(vars(client))
    assert repr(client) == f"Client(url={BASE!r}, org={ORG!r})"
    async_client = asyncio.run(AsyncClient.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned)))
    assert TOKEN not in repr(async_client)


def test_redirects_are_not_followed(canned):
    canned.add("GET", f"{API}/whoami", reply(302, headers=[("Location", "http://other.test/steal")]))
    with pytest.raises(StairError) as raised:
        Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    assert raised.value.code == "unexpected_reply"
    assert raised.value.status == 302
    assert [request.url.host for request in canned.requests] == ["stair.test"]


def test_connect_maps_a_refused_token_and_a_wrong_org(canned):
    canned.add("GET", f"{API}/whoami", error(401, "unauthenticated"))
    with pytest.raises(PermissionDeniedError):
        Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    canned.add("GET", f"{API}/whoami", error(404, "not_found"))
    with pytest.raises(NotFoundError):
        Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))


def test_connect_without_server_facts_leaves_server_none(canned):
    body = {key: value for key, value in WHOAMI.items() if key != "server"}
    canned.add("GET", f"{API}/whoami", reply(200, body))
    client = Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    assert client.server is None


def test_context_manager_closes_the_http_client(canned):
    with Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned)) as client:
        pass
    assert client._http.is_closed


def statement_params(canned, params):
    canned.add("POST", f"{API}/statements", reply(200, STATEMENT_REPLY))
    client = Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    client.statement("SELECT :p", params)
    sent = json.loads(canned.sent("POST", f"{API}/statements")[-1].content)
    return {param["name"]: (param["type"], param["value"]) for param in sent["parameters"]}


def test_param_values_map_in_the_program_order(canned):
    aware = datetime.datetime(2026, 12, 16, 12, 30, 5, 7, tzinfo=datetime.timezone(datetime.timedelta(hours=2)))
    sent = statement_params(canned, {
        "flag": True,
        "count": 1,
        "ratio": 1.5,
        "label": "x",
        "naive": datetime.datetime(2026, 12, 16, 12, 30, 5, 7),
        "aware": aware,
        "day": datetime.date(2026, 12, 16),
        "typed": Param("7", "INT"),
        "max": 2**63 - 1,
    })
    assert sent == {
        "flag": ("BOOLEAN", "true"),
        "count": ("INT", "1"),
        "ratio": ("DOUBLE", "1.5"),
        "label": ("STRING", "x"),
        "naive": ("TIMESTAMP", "2026-12-16T12:30:05.000007"),
        "aware": ("TIMESTAMP", "2026-12-16T10:30:05.000007"),
        "day": ("DATE", "2026-12-16"),
        "typed": ("INT", "7"),
        "max": ("INT", str(2**63 - 1)),
    }


@pytest.mark.parametrize("value", [2**63, -(2**63) - 1, [1], None, b"x"])
def test_param_values_outside_the_map_raise_before_sending(canned, value):
    client = Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    with pytest.raises(InvalidRequestError):
        client.statement("SELECT :p", {"p": value})
    assert canned.sent("POST", f"{API}/statements") == []


def test_sync_and_async_tables_and_describe_return_equal_results(canned):
    row = {"name": "orders", "kind": "operational", "schema_revision": 7, "warnings": []}
    canned.add("GET", f"{API}/tables", reply(200, [row]), reply(200, []), reply(200, [row]), reply(200, []))

    def use(client):
        if isinstance(client, AsyncClient):

            async def run():
                return await client.tables(), await client.table("orders").describe()

            return run()
        return client.tables(), client.table("orders").describe()

    sync_result, async_result = run_both(canned, use)
    assert sync_result == async_result
    tables, described = sync_result
    assert [table.name for table in tables] == ["orders"]
    assert described.key == ["id"]
    assert [column.name for column in described.columns] == ["id", "name"]
