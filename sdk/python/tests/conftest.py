"""A canned Table API behind `httpx.MockTransport`: no server, no network, no sleep."""

import json

import httpx
import pytest

BASE = "http://stair.test"
ORG = "acme"
TOKEN = "tok-secret"
API = f"/v1/orgs/{ORG}"

LIMITS = {"max_rows": 1000, "max_body_rows": 1000, "max_body_bytes": 1048576, "max_in_list": 100}
SERVER = {"version": "0.1.0", "features": ["files"], "limits": LIMITS}
WHOAMI = {"principal": "user:svc", "superadmin": False, "role": "admin", "right": "writer", "server": SERVER}

OPERATORS = ["eq", "neq", "gt", "gte", "lt", "lte", "in", "is", "like", "ilike"]
DESCRIBE = {
    "name": "orders",
    "kind": "operational",
    "write_mode": "upsert",
    "schema_revision": 7,
    "key": ["id"],
    "warnings": [],
    "columns": [
        {"name": "id", "type": "bigint", "nullable": False, "key": True, "operators": OPERATORS},
        {"name": "name", "type": "varchar", "nullable": True, "key": False, "operators": OPERATORS},
    ],
    "operations": {
        "read": {"allowed": True, "select": True, "order": True, "limit": True, "offset": True, "or": True},
        "insert": True,
        "upsert": {"allowed": True, "on_conflict_required": False},
        "update": True,
        "delete": True,
        "representation": True,
        "idempotency_key": True,
    },
    "limits": {"max_rows": 1000, "max_body_rows": 1000, "max_in_list": 100},
}


def reply(status, body=None, headers=()):
    """A reply factory; `body` is JSON, or bytes as written."""
    content = body if isinstance(body, bytes) else b"" if body is None else json.dumps(body).encode()
    json_header = [] if body is None or isinstance(body, bytes) else [("Content-Type", "application/json")]

    def respond(request):
        return httpx.Response(status, headers=json_header + list(headers), content=content)

    return respond


def error(status, code, retryable="no", **fields):
    body = {"code": code, "message": f"{code} message", "details": None, "hint": "",
            "retryable": retryable, "retry_after_ms": None}
    body.update(fields)
    return reply(status, body)


def raises(exception_type):
    def respond(request):
        raise exception_type("canned transport failure", request=request)

    return respond


class Canned:
    """Routes by method and URL path. Each route answers its replies in order and repeats the
    last one. Every request is kept in `requests`."""

    def __init__(self):
        self.routes = {}
        self.requests = []

    def add(self, method, path, *replies):
        self.routes[(method, path)] = list(replies)
        return self

    def __call__(self, request):
        request.read()
        self.requests.append(request)
        replies = self.routes.get((request.method, request.url.path))
        if replies is None:
            return httpx.Response(404, json={"code": "not_found", "message": f"no canned {request.url.path}",
                                             "details": None, "hint": "", "retryable": "no",
                                             "retry_after_ms": None})
        respond = replies.pop(0) if len(replies) > 1 else replies[0]
        return respond(request)

    def sent(self, method, path):
        return [r for r in self.requests if r.method == method and r.url.path == path]


@pytest.fixture
def canned():
    """A canned server that answers `whoami` with the server facts and `describe` for `orders`."""
    return (
        Canned()
        .add("GET", f"{API}/whoami", reply(200, WHOAMI))
        .add("GET", f"{API}/tables/orders/describe", reply(200, DESCRIBE, [("Stair-Schema-Revision", "7")]))
    )


@pytest.fixture
def transport(canned):
    return httpx.MockTransport(canned)


SIGNED_PUT = "https://store.test/stair-local/acme/0b6f?X-Amz-Signature=abc123"
SIGNED_GET = "https://store.test/stair-local/acme/obj-7?X-Amz-Signature=def456"
FILE = {
    "path": "reports/q3.pdf",
    "version": "6a1f0c2e-3b4d-4e5f-8a9b-0c1d2e3f4a5b",
    "size": 5,
    "sha256": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
    "content_type": "application/pdf",
    "is_delete_marker": False,
    "created_at": "2026-12-16T10:00:00Z",
    "archived_at": None,
}


def file_routes(canned):
    """Upload issue, signed PUT, register, download issue and signed GET."""
    signed_put = {"method": "PUT", "url": SIGNED_PUT, "expires_at": "2026-12-16T10:15:00Z",
                  "headers": {"content-length": "5", "content-type": "application/pdf", "if-none-match": "*"}}
    signed_get = {"method": "GET", "url": SIGNED_GET, "headers": {}, "expires_at": "2026-12-16T10:15:00Z"}
    return (
        canned.add("POST", f"{API}/files/uploads", reply(201, {"upload_id": "0b6f", "url": signed_put}))
        .add("PUT", "/stair-local/acme/0b6f", reply(200, headers=[("ETag", '"e1"')]))
        .add("POST", f"{API}/files/uploads/0b6f/register", reply(200, FILE))
        .add("GET", f"{API}/files/download", reply(200, signed_get))
        .add("GET", "/stair-local/acme/obj-7", reply(200, b"hello", [("Content-Type", "application/pdf")]))
    )
