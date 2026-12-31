"""`from_failure` and the error classes (D3, PD6, V35)."""

from types import SimpleNamespace

import httpx
import pytest
from conftest import API, BASE, LIMITS, ORG, TOKEN, WHOAMI, error, reply

from stair_sdk import (
    Client,
    ConflictError,
    InvalidRequestError,
    NotFoundError,
    PartialWriteError,
    PermissionDeniedError,
    StairError,
    RetryableError,
    TransportError,
    TruncatedResultError,
)
from stair_sdk.errors import from_failure


def failure(class_, **fields):
    values = {
        "class_": class_,
        "code": "some_code",
        "message": "Some message.",
        "details": "some details",
        "hint": "some hint",
        "retryable": "no",
        "retry_after_ms": 1500,
        "status": 409,
        "schema_revision": 7,
        "outcome_unknown": False,
        "partial": None,
        "cause": None,
    }
    values.update(fields)
    return SimpleNamespace(**values)


@pytest.mark.parametrize(
    ("class_", "error_type"),
    [
        ("not_found", NotFoundError),
        ("permission_denied", PermissionDeniedError),
        ("invalid_request", InvalidRequestError),
        ("conflict", ConflictError),
        ("retryable", RetryableError),
        ("transport", TransportError),
        ("other", StairError),
    ],
)
def test_each_class_maps_to_its_error_with_every_field(class_, error_type):
    raised = from_failure(failure(class_))
    assert type(raised) is error_type
    assert isinstance(raised, StairError)
    assert str(raised) == raised.message == "Some message."
    assert (raised.code, raised.details, raised.hint) == ("some_code", "some details", "some hint")
    assert (raised.retryable, raised.retry_after_ms) == ("no", 1500)
    assert (raised.status, raised.schema_revision) == (409, 7)


def test_transport_error_carries_outcome_unknown():
    assert from_failure(failure("transport", outcome_unknown=True)).outcome_unknown is True


def test_partial_write_error_has_range_objects_and_the_cause():
    lake_row = SimpleNamespace(index=1, status="outcome_unknown", retryable="with_care")
    partial = SimpleNamespace(
        committed=[(0, 2)],
        failed=[((2, 3), failure("invalid_request", code="invalid_record"))],
        unknown=[(3, 4)],
        not_sent=[(4, 6)],
        lake_rows=[lake_row],
    )
    cause = failure("transport", outcome_unknown=True)
    raised = from_failure(failure("partial_write", partial=partial, cause=cause))

    assert isinstance(raised, PartialWriteError)
    assert raised.committed == [range(0, 2)]
    ((rows, row_error),) = raised.failed
    assert rows == range(2, 3)
    assert isinstance(row_error, InvalidRequestError)
    assert row_error.code == "invalid_record"
    assert raised.unknown == [range(3, 4)]
    assert raised.not_sent == [range(4, 6)]
    assert raised.rows == [lake_row]
    assert isinstance(raised.__cause__, TransportError)
    assert raised.__cause__.outcome_unknown is True


def test_truncated_result_error_is_a_stair_error():
    assert issubclass(TruncatedResultError, StairError)


def test_a_two_chunk_write_stopped_by_the_second_chunk_raises_partial_write(canned):
    server = {**WHOAMI["server"], "limits": {**LIMITS, "max_body_rows": 1}}
    canned.add("GET", f"{API}/whoami", reply(200, {**WHOAMI, "server": server}))
    canned.add("POST", f"{API}/tables/orders", reply(201), error(400, "invalid_record"))
    client = Client.connect(BASE, TOKEN, ORG, transport=httpx.MockTransport(canned))

    with pytest.raises(PartialWriteError) as raised:
        client.table("orders").insert([{"id": 1}, {"id": 2}]).execute()

    partial = raised.value
    assert partial.committed == [range(0, 1)]
    ((rows, row_error),) = partial.failed
    assert rows == range(1, 2)
    assert isinstance(row_error, InvalidRequestError)
    assert (row_error.code, row_error.status) == ("invalid_record", 400)
    assert partial.unknown == [] and partial.not_sent == []
    assert isinstance(partial.__cause__, InvalidRequestError)
    assert partial.__cause__.code == "invalid_record"
