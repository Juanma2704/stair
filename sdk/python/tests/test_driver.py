"""The drivers: fault mapping (PD9), per-attempt timeout (PD20), sleeps, redirects (V31)."""

import asyncio

import httpx
import pytest
from conftest import API, BASE, ORG, TOKEN, Canned, error, raises, reply

from stair_sdk import Client, StairError, RetryableError, TransportError, _core
from stair_sdk._driver import AsyncDriver, SyncDriver


class RecordingOperation:
    """A core operation whose `fault` calls are kept."""

    def __init__(self, operation):
        self.operation = operation
        self.faults = []

    def begin(self):
        return self.operation.begin()

    def reply(self, status, headers, body):
        return self.operation.reply(status, headers, body)

    def fault(self, sent):
        self.faults.append(sent)
        return self.operation.fault(sent)


def whoami_operation():
    return RecordingOperation(_core.Session(BASE, ORG, TOKEN).whoami())


def sync_driver(canned, sleeps, **client_options):
    http = httpx.Client(transport=httpx.MockTransport(canned), follow_redirects=False, **client_options)
    return SyncDriver(http, sleep=sleeps.append)


def async_run(canned, sleeps, operation):
    async def sleep(seconds):
        sleeps.append(seconds)

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(canned), follow_redirects=False) as http:
            return await AsyncDriver(http, sleep=sleep).run(operation, "whoami")

    return asyncio.run(run())


@pytest.mark.parametrize(
    ("exception_type", "sent"),
    [
        (httpx.ConnectError, False),
        (httpx.ConnectTimeout, False),
        (httpx.ReadTimeout, True),
        (httpx.RemoteProtocolError, True),
        (httpx.WriteError, True),
    ],
)
def test_transport_failures_map_to_the_two_faults(exception_type, sent):
    canned = Canned().add("GET", f"{API}/whoami", raises(exception_type))
    for run in (
        lambda operation, sleeps: sync_driver(canned, sleeps).run(operation, "whoami"),
        lambda operation, sleeps: async_run(canned, sleeps, operation),
    ):
        operation = whoami_operation()
        sleeps = []
        with pytest.raises(TransportError) as raised:
            run(operation, sleeps)
        assert operation.faults == [sent] * 3
        assert raised.value.outcome_unknown is sent
        assert sleeps == [0.2, 0.4]


def test_a_retry_after_a_fault_sends_again_and_succeeds():
    canned = Canned().add("GET", f"{API}/whoami", raises(httpx.ReadTimeout), reply(200, {"principal": "p", "superadmin": False, "role": None}))
    operation = whoami_operation()
    sleeps = []
    done, kept = sync_driver(canned, sleeps).run(operation, "whoami")
    assert done.kind == "whoami"
    assert kept is None
    assert operation.faults == [True]
    assert sleeps == [0.2]


def test_each_attempt_carries_the_timeout():
    canned = Canned().add("GET", f"{API}/whoami", error(503, "unavailable", retryable="yes"))
    sleeps = []
    with pytest.raises(RetryableError):
        sync_driver(canned, sleeps, timeout=30.0).run(whoami_operation(), "whoami")
    timeouts = [request.extensions["timeout"] for request in canned.requests]
    assert timeouts == [{"connect": 30.0, "read": 30.0, "write": 30.0, "pool": 30.0}] * 3
    assert sleeps == [0.2, 0.4]


def test_connect_defaults_the_timeout_to_thirty_seconds_and_takes_another(canned):
    Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))
    Client.connect(BASE, TOKEN, ORG, timeout=5.0, transport=httpx.MockTransport(canned))
    assert [request.extensions["timeout"]["read"] for request in canned.requests] == [30.0, 5.0]


def test_a_redirect_is_handed_to_the_core_and_not_followed():
    canned = Canned().add("GET", f"{API}/whoami", reply(307, headers=[("Location", "http://other.test/")]))
    with pytest.raises(StairError) as raised:
        sync_driver(canned, []).run(whoami_operation(), "whoami")
    assert (raised.value.code, raised.value.status) == ("unexpected_reply", 307)
    assert len(canned.requests) == 1
