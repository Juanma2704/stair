"""Interceptors per attempt, masked, read-only on signed URLs (PD10, V32)."""

import httpx
import pytest
from conftest import API, BASE, ORG, TOKEN, Canned, error, file_routes

from stair_sdk import Client, InvalidRequestError, RetryableError, _core
from stair_sdk._driver import SyncDriver


class Recorder:
    def __init__(self, change=None):
        self.requests = []
        self.replies = []
        self.change = change

    def on_request(self, request):
        self.requests.append((request.operation, request.attempt, request.signed, dict(request.headers)))
        if self.change is not None:
            self.change(request)

    def on_reply(self, request, reply):
        self.replies.append((request.attempt, reply.status))


def test_three_attempts_give_three_calls_numbered_one_to_three():
    canned = Canned().add("GET", f"{API}/whoami", error(503, "unavailable", retryable="yes"))
    recorder = Recorder()
    http = httpx.Client(transport=httpx.MockTransport(canned), follow_redirects=False)
    driver = SyncDriver(http, [recorder], sleep=lambda seconds: None)
    with pytest.raises(RetryableError):
        driver.run(_core.Session(BASE, ORG, TOKEN).whoami(), "whoami")

    assert [attempt for _, attempt, _, _ in recorder.requests] == [1, 2, 3]
    assert recorder.replies == [(1, 503), (2, 503), (3, 503)]
    for operation, _, signed, headers in recorder.requests:
        assert (operation, signed) == ("whoami", False)
        assert headers["Authorization"] == "Bearer ***"
        assert TOKEN not in str(headers)


def test_an_added_header_is_sent_and_the_token_stays(canned):
    def add_trace(request):
        request.headers["traceparent"] = "00-abc-01"

    Client.connect(BASE, TOKEN, ORG, interceptors=[Recorder(add_trace)], transport=httpx.MockTransport(canned))
    (sent,) = canned.requests
    assert sent.headers["traceparent"] == "00-abc-01"
    assert sent.headers["authorization"] == f"Bearer {TOKEN}"


@pytest.mark.parametrize("name", ["Authorization", "authorization"])
def test_setting_authorization_raises_before_sending(canned, name):
    def steal(request):
        request.headers[name] = "Bearer other"

    with pytest.raises(InvalidRequestError):
        Client.connect(BASE, TOKEN, ORG, interceptors=[Recorder(steal)], transport=httpx.MockTransport(canned))
    assert canned.requests == []


def test_removing_authorization_raises(canned):
    def remove(request):
        del request.headers["Authorization"]

    with pytest.raises(InvalidRequestError):
        Client.connect(BASE, TOKEN, ORG, interceptors=[Recorder(remove)], transport=httpx.MockTransport(canned))


def test_any_change_on_a_signed_view_raises(canned):
    def change_signed(request):
        if request.signed:
            request.headers["x-extra"] = "1"

    recorder = Recorder(change_signed)
    client = Client.connect(BASE, TOKEN, ORG, interceptors=[recorder], transport=httpx.MockTransport(file_routes(canned)))
    with pytest.raises(InvalidRequestError):
        client.files.upload("reports/q3.pdf", b"hello")
    assert canned.sent("PUT", "/stair-local/acme/0b6f") == []
    assert canned.sent("POST", f"{API}/files/uploads/0b6f/register") == []
    assert [(operation, signed) for operation, _, signed, _ in recorder.requests] == [
        ("whoami", False),
        ("upload", False),
        ("upload", True),
    ]
    assert "Authorization" not in recorder.requests[-1][3]


def test_signed_requests_reach_interceptors_read_only(canned):
    recorder = Recorder()
    client = Client.connect(BASE, TOKEN, ORG, interceptors=[recorder], transport=httpx.MockTransport(file_routes(canned)))
    client.files.download("reports/q3.pdf")
    assert [(operation, attempt, signed) for operation, attempt, signed, _ in recorder.requests] == [
        ("whoami", 1, False),
        ("download", 1, False),
        ("download", 2, True),
    ]
    assert recorder.replies[-1] == (2, 200)


def test_the_view_is_read_only_in_on_reply(canned):
    class LateChange:
        def on_reply(self, request, reply):
            request.headers["x-late"] = "1"

    with pytest.raises(InvalidRequestError):
        Client.connect(BASE, TOKEN, ORG, interceptors=[LateChange()], transport=httpx.MockTransport(canned))
