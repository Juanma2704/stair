"""Files over `httpx.MockTransport`: size and SHA-256 computed here, payload sent to the signed
URL with its signed headers only, kept download bytes (PD4, PD5)."""

import asyncio
import hashlib
import json

import httpx
import pytest
from conftest import API, BASE, FILE, ORG, SIGNED_PUT, TOKEN, WHOAMI, file_routes, reply

from stair_sdk import AsyncClient, Client, FileInfo, InvalidRequestError

DATA = b"hello"


def connect(canned):
    return Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(file_routes(canned)))


def test_upload_sends_size_sha256_and_the_payload_to_the_signed_url(canned):
    info = connect(canned).files.upload("reports/q3.pdf", DATA, content_type="application/pdf")

    issue = json.loads(canned.sent("POST", f"{API}/files/uploads")[0].content)
    assert issue == {
        "path": "reports/q3.pdf",
        "size": len(DATA),
        "content_type": "application/pdf",
        "sha256": hashlib.sha256(DATA).hexdigest(),
    }
    (put,) = canned.sent("PUT", "/stair-local/acme/0b6f")
    assert str(put.url) == SIGNED_PUT
    assert put.content == DATA
    assert "authorization" not in put.headers
    assert (put.headers["content-type"], put.headers["if-none-match"]) == ("application/pdf", "*")
    assert len(canned.sent("POST", f"{API}/files/uploads/0b6f/register")) == 1
    assert info == FileInfo(**FILE)


def test_download_returns_the_kept_bytes(canned):
    assert connect(canned).files.download("reports/q3.pdf") == DATA
    (issue,) = canned.sent("GET", f"{API}/files/download")
    assert issue.url.params["path"] == "reports/q3.pdf"
    (signed,) = canned.sent("GET", "/stair-local/acme/obj-7")
    assert "authorization" not in signed.headers


def test_list_and_delete(canned):
    page = {"entries": [{"type": "folder", "path": "reports/2026/"}, {**FILE, "type": "file"}], "next_cursor": "c2"}
    canned.add("GET", f"{API}/files", reply(200, page)).add("DELETE", f"{API}/files", reply(200, {}))
    client = connect(canned)

    listing = client.files.list("reports/", cursor="c1", limit=2)
    assert listing.files == [FileInfo(**FILE)]
    assert listing.folders == ["reports/2026/"]
    assert listing.next_cursor == "c2"
    assert dict(canned.sent("GET", f"{API}/files")[0].url.params) == {"prefix": "reports/", "cursor": "c1", "limit": "2"}

    assert client.files.delete("reports/q3.pdf") is None
    assert canned.sent("DELETE", f"{API}/files")[0].url.params["path"] == "reports/q3.pdf"


def test_async_files_match_the_sync_files(canned):
    async def run():
        client = await AsyncClient.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(file_routes(canned)))
        return await client.files.upload("reports/q3.pdf", DATA), await client.files.download("x")

    info, data = asyncio.run(run())
    assert info == FileInfo(**FILE)
    assert data == DATA
    assert canned.sent("PUT", "/stair-local/acme/0b6f")[0].content == DATA


def test_files_feature_missing_raises_before_any_file_request(canned):
    server = {**WHOAMI["server"], "features": []}
    canned.add("GET", f"{API}/whoami", reply(200, {**WHOAMI, "server": server}))
    with pytest.raises(InvalidRequestError) as raised:
        connect(canned).files.upload("a", DATA)
    assert raised.value.code == "feature_missing"
    assert [request.url.path for request in canned.requests] == [f"{API}/whoami"]
