"""`stair_sdk._core` driven with canned reply bytes: no server, no httpx."""

import json

import pytest

from stair_sdk import _core

BASE = "http://stair.test"
JSON = [("Content-Type", "application/json")]

SERVER = {
    "version": "0.1.0",
    "features": ["files"],
    "limits": {
        "max_rows": 1000,
        "max_body_rows": 1000,
        "max_body_bytes": 1048576,
        "max_in_list": 100,
    },
}

WHOAMI = {
    "principal": "user:svc",
    "superadmin": False,
    "role": "admin",
    "right": "writer",
    "server": SERVER,
}

DESCRIBE = {
    "name": "orders",
    "kind": "operational",
    "write_mode": "upsert",
    "schema_revision": 7,
    "key": ["id"],
    "warnings": [],
    "columns": [
        {
            "name": "id",
            "type": "bigint",
            "nullable": False,
            "key": True,
            "operators": ["eq", "neq", "gt", "gte", "lt", "lte", "in", "is"],
        },
        {
            "name": "name",
            "type": "varchar",
            "nullable": True,
            "key": False,
            "operators": ["eq", "neq", "gt", "gte", "lt", "lte", "in", "is", "ilike"],
        },
    ],
    "operations": {
        "read": {
            "allowed": True,
            "select": True,
            "order": True,
            "limit": True,
            "offset": True,
            "or": True,
        },
        "insert": True,
        "upsert": {"allowed": True, "on_conflict_required": False},
        "update": True,
        "delete": True,
        "representation": True,
        "idempotency_key": True,
    },
    "limits": {"max_rows": 1000, "max_body_rows": 1000, "max_in_list": 3},
}


def body(value):
    return json.dumps(value).encode()


def session():
    return _core.Session(BASE, "acme", "tok-secret")


def test_whoami_send_then_done_with_server_facts():
    client = session()
    operation = client.whoami()

    step = operation.begin()
    assert isinstance(step, _core.Send)
    assert step.method == "GET"
    assert step.url == f"{BASE}/v1/orgs/acme/whoami"
    assert ("Authorization", "Bearer tok-secret") in step.headers
    assert step.masked_headers == [("Authorization", "Bearer ***")]
    assert step.body is None
    assert step.payload is False
    assert step.keep_body is False
    assert step.delay_ms == 0

    done = operation.reply(200, JSON, body(WHOAMI))
    assert isinstance(done, _core.Done)
    assert done.kind == "whoami"
    assert json.loads(done.body)["principal"] == "user:svc"
    assert json.loads(done.server) == SERVER
    assert json.loads(client.server()) == SERVER
    assert done.rows is None

    # A terminal step repeats.
    assert operation.reply(200, JSON, body(WHOAMI)).kind == "whoami"


def test_read_fetches_describe_then_the_page():
    operation = session().read(
        "orders",
        "id,name",
        [_core.Filter("id", "gt", "0")],
        [_core.Order("id", True, "last")],
        2,
        None,
    )

    describe = operation.begin()
    assert isinstance(describe, _core.Send)
    assert describe.url == f"{BASE}/v1/orgs/acme/tables/orders/describe"

    page = operation.reply(200, JSON + [("Stair-Schema-Revision", "7")], body(DESCRIBE))
    assert isinstance(page, _core.Send)
    assert page.method == "GET"
    assert page.url == (
        f"{BASE}/v1/orgs/acme/tables/orders"
        "?select=id%2Cname&id=gt.0&order=id.desc.nullslast&limit=2"
    )

    headers = JSON + [
        ("Stair-Schema-Revision", "7"),
        ("Content-Range", "0-1/*"),
        ("Link", '</v1/orgs/acme/tables/orders?limit=2&offset=2>; rel="next"'),
    ]
    done = operation.reply(200, headers, body([{"id": 1, "name": "a"}, {"id": 2, "name": None}]))
    assert isinstance(done, _core.Done)
    assert done.kind == "read"
    assert json.loads(done.rows) == [{"id": 1, "name": "a"}, {"id": 2, "name": None}]
    assert json.loads(done.columns) == [["id", "bigint"], ["name", "varchar"]]
    assert done.has_more is True
    assert done.schema_revision == 7
    assert done.truncated is None


def test_error_reply_is_fail_with_failure_attributes():
    operation = session().whoami()
    operation.begin()

    error = {
        "code": "unauthenticated",
        "message": "The token is not valid.",
        "details": None,
        "hint": "Sign in again.",
        "retryable": "no",
        "retry_after_ms": None,
    }
    fail = operation.reply(401, JSON, body(error))
    assert isinstance(fail, _core.Fail)
    failure = fail.failure
    assert isinstance(failure, _core.Failure)
    assert failure.class_ == "permission_denied"
    assert failure.code == "unauthenticated"
    assert failure.message == "The token is not valid."
    assert failure.hint == "Sign in again."
    assert failure.retryable == "no"
    assert failure.retry_after_ms is None
    assert failure.status == 401
    assert failure.outcome_unknown is False
    assert failure.partial is None
    assert failure.cause is None


def test_lost_reply_after_the_budget_fails_transport():
    operation = session().whoami()
    step = operation.begin()
    delays = []
    while isinstance(step, _core.Send):
        delays.append(step.delay_ms)
        step = operation.fault(True)

    assert delays == [0, 200, 400]
    assert step.failure.class_ == "transport"
    assert step.failure.outcome_unknown is True


def test_session_refusal_raises_value_error_carrying_the_failure():
    with pytest.raises(ValueError) as raised:
        _core.Session("ftp://stair.test", "acme", "tok-secret")

    failure = raised.value.failure
    assert isinstance(failure, _core.Failure)
    assert failure.class_ == "invalid_request"
    assert failure.status is None
    assert str(raised.value) == failure.message
