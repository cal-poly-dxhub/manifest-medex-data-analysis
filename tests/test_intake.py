import asyncio
import base64
import gzip
import http.client
import json
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Any

import pytest
import uvicorn
from intake import server
from intake.server import IntakeError, IntakeSettings

SECRET = "s3cr3t-value-with-enough-entropy-0123456789ab"  # noqa: S105 - test fixture
SECOND_SECRET = "an0ther-s3cret-for-the-second-sender-0123456"  # noqa: S105 - test fixture
HL7 = (
    b"MSH|^~\\&|SYNTH|FAC|DEST|DEST|20260810120000||ADT^A08|MSG-1|P|2.5.1\r"
    b"PID|1||12345^^^KHS||DOE^JANE\r"
)
CCDA = b"<ClinicalDocument xmlns='urn:hl7-org:v3'/>"
RECEIVED = datetime(2026, 11, 18, 17, 0, tzinfo=UTC)


def _settings(**overrides: Any) -> IntakeSettings:
    values: dict[str, Any] = {
        "raw_bucket": "raw-bucket",
        "archive_bucket": "archive-bucket",
        "senders": {"rhapsody": SECRET, "healthshare": SECOND_SECRET},
        "max_request_bytes": 1024 * 1024,
        "max_hl7_object_bytes": 512 * 1024,
        "max_ccda_object_bytes": 1024 * 1024,
    }
    values.update(overrides)
    return IntakeSettings(**values)


def _envelope(**overrides: Any) -> dict[str, Any]:
    envelope: dict[str, Any] = {
        "sourceMessageId": "MSG-1",
        "messageDate": "2026-11-18T09:30:00-08:00",
        "clinicalMessageType": "HL7V2",
        "eventType": "ADT_A08",
        "sourceFacilityId": "ARR_CA_ARMC_H",
        "sourceFacility": "Synthetic Facility",
        "patientId": "12345",
        "patientIdAa": "KHS",
        "patientMpiId": "MPI-1",
        "otherAttributes": {"isPartTwo": True},
        "contents": [{"processedLevel": "RAW", "content": base64.b64encode(HL7).decode()}],
    }
    envelope.update(overrides)
    return envelope


def _token(scheme: str, sender: str = "rhapsody", secret: str = SECRET) -> str:
    return f"{scheme} " + base64.b64encode(f"{sender}:{secret}".encode()).decode()


class FakeS3:
    def __init__(self, *, fail: bool = False) -> None:
        self.puts: list[dict[str, Any]] = []
        self.fail = fail

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        if self.fail:
            msg = "s3 unavailable"
            raise ConnectionError(msg)
        self.puts.append(kwargs)
        return {"VersionId": f"v{len(self.puts)}"}


# ---- authentication -------------------------------------------------------------------


@pytest.mark.parametrize("scheme", ["ApiKey", "Basic", "apikey", "BASIC"])
def test_valid_apikey_and_basic_credentials_authenticate(scheme: str) -> None:
    assert server.authenticate(_token(scheme), _settings()) == "rhapsody"


@pytest.mark.parametrize(
    "header",
    [
        None,
        "",
        _token("ApiKey", secret="wrong"),  # noqa: S106
        _token("ApiKey", sender="someone-else"),
        _token("Bearer"),
        "ApiKey not-base64!!",
        "ApiKey " + base64.b64encode(b"no-separator").decode(),
        "ApiKey",
    ],
)
def test_invalid_credentials_are_rejected(header: str | None) -> None:
    assert server.authenticate(header, _settings()) is None


def test_missing_configured_secret_rejects_everyone() -> None:
    settings = _settings(senders={"rhapsody": ""})
    assert server.authenticate(_token("ApiKey", secret=""), settings) is None
    assert server.authenticate(_token("ApiKey"), _settings(senders={})) is None


def test_each_sender_authenticates_only_with_its_own_key() -> None:
    settings = _settings()
    assert server.authenticate(_token("ApiKey"), settings) == "rhapsody"
    assert (
        server.authenticate(_token("ApiKey", "healthshare", SECOND_SECRET), settings)
        == "healthshare"
    )
    # A valid key presented under the other sender's id is rejected both ways.
    assert server.authenticate(_token("ApiKey", "healthshare", SECRET), settings) is None
    assert server.authenticate(_token("ApiKey", "rhapsody", SECOND_SECRET), settings) is None


# ---- validation and key layout --------------------------------------------------------


def test_hl7_request_maps_to_stable_keys_and_sidecar_without_content() -> None:
    message = server.parse_request(
        json.dumps(_envelope()).encode(),
        settings=_settings(),
        received_at=RECEIVED,
        sender="rhapsody",
    )

    assert message.raw_key == "incoming/hl7/participant=ARR_CA_ARMC_H/2026/11/18/MSG-1.hl7"
    assert message.envelope_key == "envelopes/hl7/participant=ARR_CA_ARMC_H/2026/11/18/MSG-1.json"
    assert message.content == HL7
    assert message.envelope["patientMpiId"] == "MPI-1"
    assert message.envelope["intakeReceivedAt"] == "2026-11-18T17:00:00Z"
    assert message.envelope["intakeSender"] == "rhapsody"
    assert message.envelope["selectedContentIndex"] == 0
    assert "content" not in json.dumps(message.envelope["contents"])
    assert "MSG-1" not in message.message_ref


def test_ccda_request_routes_to_ccda_lane() -> None:
    envelope = _envelope(
        clinicalMessageType="CCDA",
        contents=[{"processedLevel": "RAW", "content": base64.b64encode(CCDA).decode()}],
    )
    message = server.parse_request(
        json.dumps(envelope).encode(), settings=_settings(), received_at=RECEIVED, sender="rhapsody"
    )
    assert message.raw_key.startswith("incoming/ccda/participant=ARR_CA_ARMC_H/")
    assert message.raw_key.endswith(".xml")
    assert message.content == CCDA


PROCESSED = b"MSH|^~\\&|ENGINE|FAC|DQ|DQ|20261118093000||ADT^A08|MSG-1|P|2.5\rPID|1||12345^^^KHS\r"


def _parse(contents: list[dict[str, str]]) -> server.AcceptedMessage:
    return server.parse_request(
        json.dumps(_envelope(contents=contents)).encode(),
        settings=_settings(),
        received_at=RECEIVED,
        sender="rhapsody",
    )


def _entry(level: str, content: bytes) -> dict[str, str]:
    return {"processedLevel": level, "content": base64.b64encode(content).decode()}


def test_processed_content_is_preferred_over_raw() -> None:
    message = _parse([_entry("RAW", HL7), _entry("PROCESSED", PROCESSED)])
    assert message.content == PROCESSED
    assert message.content_index == 1
    assert message.envelope["selectedContentIndex"] == 1
    assert message.envelope["selectedProcessedLevel"] == "PROCESSED"
    # Same destination as a RAW message: the key does not depend on the level.
    assert message.raw_key == "incoming/hl7/participant=ARR_CA_ARMC_H/2026/11/18/MSG-1.hl7"
    # Content is never copied into the sidecar, whichever entry was chosen.
    assert all("content" not in entry for entry in message.envelope["contents"])


def test_raw_content_is_used_when_there_is_no_processed_entry() -> None:
    message = _parse([_entry("RAW", HL7)])
    assert message.content == HL7
    assert message.content_index == 0
    assert message.envelope["selectedProcessedLevel"] == "RAW"


def test_processed_only_request_is_accepted() -> None:
    message = _parse([_entry("PROCESSED", PROCESSED)])
    assert message.content == PROCESSED
    assert message.envelope["selectedProcessedLevel"] == "PROCESSED"


def test_first_processed_entry_wins() -> None:
    second = PROCESSED.replace(b"MSG-1", b"MSG-2")
    message = _parse(
        [_entry("PROCESSED", PROCESSED), _entry("RAW", HL7), _entry("PROCESSED", second)]
    )
    assert message.content == PROCESSED
    assert message.content_index == 0


def test_unchosen_entry_is_not_decoded() -> None:
    # Only the chosen entry is decoded, so a bad RAW copy does not block a valid PROCESSED one.
    message = _parse([{"processedLevel": "RAW", "content": "@@@"}, _entry("PROCESSED", PROCESSED)])
    assert message.content == PROCESSED


def test_invalid_chosen_content_is_still_rejected() -> None:
    with pytest.raises(IntakeError) as raised:
        _parse([_entry("RAW", HL7), {"processedLevel": "PROCESSED", "content": "@@@"}])
    assert raised.value.status == HTTPStatus.BAD_REQUEST
    assert "base64" in raised.value.message


def test_sidecar_and_metadata_record_the_authenticated_sender() -> None:
    s3 = FakeS3()
    body = json.dumps(_envelope()).encode()
    message = server.parse_request(
        body, settings=_settings(), received_at=RECEIVED, sender="healthshare"
    )
    server.store(
        s3,
        body,
        message,
        settings=_settings(),
        received_at=RECEIVED,
        request_id="req-2",
        sender="healthshare",
    )
    _, sidecar, raw = s3.puts
    assert json.loads(sidecar["Body"])["intakeSender"] == "healthshare"
    assert raw["Metadata"]["intake-sender"] == "healthshare"


def test_mime_wrapped_base64_is_accepted() -> None:
    encoded = base64.encodebytes(HL7).decode()  # 76-character lines
    envelope = _envelope(contents=[{"processedLevel": "RAW", "content": encoded}])
    message = server.parse_request(
        json.dumps(envelope).encode(), settings=_settings(), received_at=RECEIVED, sender="rhapsody"
    )
    assert message.content == HL7


def test_unsafe_identifiers_are_hashed_into_keys() -> None:
    envelope = _envelope(sourceMessageId="../../etc/passwd", sourceFacilityId="A B/C")
    message = server.parse_request(
        json.dumps(envelope).encode(), settings=_settings(), received_at=RECEIVED, sender="rhapsody"
    )
    assert ".." not in message.raw_key
    assert message.raw_key.startswith("incoming/hl7/participant=x-")
    assert message.raw_key.count("/") == 6


@pytest.mark.parametrize(
    ("change", "status", "text"),
    [
        ({"patientId": None}, HTTPStatus.BAD_REQUEST, "patientId"),
        ({"patientIdAa": ""}, HTTPStatus.BAD_REQUEST, "patientIdAa"),
        ({"sourceFacilityId": None}, HTTPStatus.BAD_REQUEST, "sourceFacilityId"),
        ({"clinicalMessageType": "OTHER"}, HTTPStatus.BAD_REQUEST, "HL7V2 or CCDA"),
        ({"messageDate": "yesterday"}, HTTPStatus.BAD_REQUEST, "messageDate"),
        ({"sourceLastUpdatedTime": "soon"}, HTTPStatus.BAD_REQUEST, "sourceLastUpdatedTime"),
        ({"otherAttributes": ["x"]}, HTTPStatus.BAD_REQUEST, "otherAttributes"),
        ({"contents": []}, HTTPStatus.BAD_REQUEST, "contents"),
        (
            {"contents": [{"processedLevel": "X", "content": "QQ=="}]},
            HTTPStatus.BAD_REQUEST,
            "processedLevel",
        ),
        (
            {"contents": [{"processedLevel": "RAW", "content": "@@@"}]},
            HTTPStatus.BAD_REQUEST,
            "base64",
        ),
        (
            {"contents": [{"processedLevel": "RAW", "content": ""}]},
            HTTPStatus.BAD_REQUEST,
            "base64",
        ),
    ],
)
def test_invalid_envelopes_are_rejected(
    change: dict[str, Any], status: HTTPStatus, text: str
) -> None:
    with pytest.raises(IntakeError) as raised:
        server.parse_request(
            json.dumps(_envelope(**change)).encode(),
            settings=_settings(),
            received_at=RECEIVED,
            sender="rhapsody",
        )
    assert raised.value.status == status
    assert text in raised.value.message


def test_oversized_decoded_content_is_rejected_with_413() -> None:
    big = base64.b64encode(b"M" * 600 * 1024).decode()
    envelope = _envelope(contents=[{"processedLevel": "RAW", "content": big}])
    with pytest.raises(IntakeError) as raised:
        server.parse_request(
            json.dumps(envelope).encode(),
            settings=_settings(),
            received_at=RECEIVED,
            sender="rhapsody",
        )
    assert raised.value.status == HTTPStatus.REQUEST_ENTITY_TOO_LARGE


def test_non_json_body_is_rejected() -> None:
    with pytest.raises(IntakeError) as raised:
        server.parse_request(
            b"not json", settings=_settings(), received_at=RECEIVED, sender="rhapsody"
        )
    assert raised.value.status == HTTPStatus.BAD_REQUEST


def test_store_archives_then_writes_sidecar_then_message_with_version_link() -> None:
    s3 = FakeS3()
    body = json.dumps(_envelope()).encode()
    message = server.parse_request(
        body, settings=_settings(), received_at=RECEIVED, sender="rhapsody"
    )

    server.store(
        s3,
        body,
        message,
        settings=_settings(),
        received_at=RECEIVED,
        request_id="req-1",
        sender="rhapsody",
    )

    archive, sidecar, raw = s3.puts
    assert archive["Bucket"] == "archive-bucket"
    assert archive["Key"] == "requests/2026/11/18/req-1.json.gz"
    assert gzip.decompress(archive["Body"]) == body
    assert sidecar["Key"] == message.envelope_key
    assert json.loads(sidecar["Body"])["patientId"] == "12345"
    assert raw["Key"] == message.raw_key
    assert raw["Body"] == HL7
    assert raw["Metadata"] == {"intake-sender": "rhapsody", "envelope-version-id": "v2"}


# ---- HTTP behavior (real server on loopback) --------------------------------------------


@contextmanager
def _uvicorn(s3: FakeS3, budget_bytes: int = 64 * 1024 * 1024, **settings: Any) -> Iterator[int]:
    """Run the real FastAPI app on Uvicorn, bound to loopback, for the duration of a test."""
    app = server.create_app(_settings(**settings), s3, server.ByteBudget(budget_bytes))
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    config = uvicorn.Config(app, access_log=False, log_config=None, lifespan="off")
    uvicorn_server = uvicorn.Server(config)
    thread = threading.Thread(target=uvicorn_server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not uvicorn_server.started:
        if time.monotonic() > deadline:
            msg = "uvicorn did not start"
            raise RuntimeError(msg)
        time.sleep(0.01)
    try:
        yield sock.getsockname()[1]
    finally:
        uvicorn_server.should_exit = True
        thread.join(timeout=10)
        sock.close()


@pytest.fixture
def running() -> Iterator[tuple[int, FakeS3, list[IntakeSettings]]]:
    s3 = FakeS3()
    with _uvicorn(s3) as port:
        yield port, s3, [_settings()]


def _request(
    port: int,
    method: str,
    path: str,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], dict[str, Any]]:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    connection.request(method, path, body=body, headers=headers or {})
    response = connection.getresponse()
    payload = json.loads(response.read() or b"{}")
    result = (response.status, {k.lower(): v for k, v in response.getheaders()}, payload)
    connection.close()
    return result


def test_unauthenticated_post_is_denied_by_the_gate_before_any_write(running: Any) -> None:
    port, s3, _ = running
    status, headers, payload = _request(
        port,
        "POST",
        "/prism/ods/clinical-message",
        json.dumps(_envelope()).encode(),
        {"Content-Type": "application/json"},
    )
    assert status == 401
    assert headers["www-authenticate"] == server.REALM
    assert payload["importStatus"]["status"] == "FAILED"
    assert s3.puts == []


def test_wrong_key_is_denied(running: Any) -> None:
    port, s3, _ = running
    status, _, _ = _request(
        port,
        "POST",
        "/prism/ods/clinical-message",
        json.dumps(_envelope()).encode(),
        {"Authorization": _token("ApiKey", secret="nope")},  # noqa: S106
    )
    assert status == 401
    assert s3.puts == []


def test_authenticated_post_is_stored_and_acknowledged(running: Any) -> None:
    port, s3, _ = running
    status, _, payload = _request(
        port,
        "POST",
        "/prism/ods/clinical-message",
        json.dumps(_envelope()).encode(),
        {"Authorization": _token("ApiKey"), "Content-Type": "application/json"},
    )
    assert status == 200
    assert payload["importStatus"]["status"] == "SUCCESS"
    assert payload["importStatus"]["contentIndex"] == 0
    assert payload["importStatus"]["Id"]
    assert [put["Bucket"] for put in s3.puts] == ["archive-bucket", "raw-bucket", "raw-bucket"]


def test_short_path_alias_and_basic_auth_work(running: Any) -> None:
    port, s3, _ = running
    status, _, _ = _request(
        port,
        "POST",
        "/clinical-message",
        json.dumps(_envelope()).encode(),
        {"Authorization": _token("Basic")},
    )
    assert status == 200
    assert len(s3.puts) == 3


def test_second_sender_is_accepted_over_http_and_attributed(running: Any) -> None:
    port, s3, _ = running
    status, _, payload = _request(
        port,
        "POST",
        "/prism/ods/clinical-message",
        json.dumps(_envelope()).encode(),
        {"Authorization": _token("ApiKey", "healthshare", SECOND_SECRET)},
    )
    assert status == 200
    assert payload["importStatus"]["status"] == "SUCCESS"
    assert s3.puts[-1]["Metadata"]["intake-sender"] == "healthshare"


def test_request_over_the_size_cap_is_refused_without_reading(running: Any) -> None:
    port, s3, _ = running
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    connection.putrequest("POST", "/prism/ods/clinical-message")
    connection.putheader("Authorization", _token("ApiKey"))
    connection.putheader("Content-Length", str(5 * 1024 * 1024))
    connection.endheaders()
    response = connection.getresponse()
    assert response.status == 413
    connection.close()
    assert s3.puts == []


def test_invalid_envelope_returns_400_and_stores_nothing(running: Any) -> None:
    port, s3, _ = running
    status, _, payload = _request(
        port,
        "POST",
        "/prism/ods/clinical-message",
        json.dumps(_envelope(patientId=None)).encode(),
        {"Authorization": _token("ApiKey")},
    )
    assert status == 400
    assert "patientId" in payload["importStatus"]["message"]
    assert s3.puts == []


def test_health_is_open_but_status_requires_auth(running: Any) -> None:
    port, _, _ = running
    assert _request(port, "GET", "/healthz")[0] == 200
    assert _request(port, "GET", "/status")[0] == 401
    assert _request(port, "GET", "/status", headers={"Authorization": _token("ApiKey")})[0] == 200
    assert _request(port, "GET", "/anything")[0] == 404


def test_storage_failure_returns_retryable_503() -> None:
    s3 = FakeS3(fail=True)
    with _uvicorn(s3) as port:
        status, headers, _ = _request(
            port,
            "POST",
            "/prism/ods/clinical-message",
            json.dumps(_envelope()).encode(),
            {"Authorization": _token("ApiKey")},
        )
    assert status == 503
    assert headers["retry-after"] == "5"


def test_settings_from_environment_and_fail_closed_main(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = server.settings_from_environment(
        {
            "RAW_BUCKET": "r",
            "ARCHIVE_BUCKET": "a",
            "INTAKE_SENDER_IDS": "rhapsody, healthshare",
            "INTAKE_API_SECRET_RHAPSODY": "k1",
            "INTAKE_API_SECRET_HEALTHSHARE": "k2",
            "MAX_REQUEST_BYTES": "10",
        }
    )
    assert settings.max_request_bytes == 10
    assert settings.senders == {"rhapsody": "k1", "healthshare": "k2"}
    # Earlier single-sender deployments: INTAKE_SENDER_ID with INTAKE_API_SECRET.
    legacy = server.settings_from_environment(
        {
            "RAW_BUCKET": "r",
            "ARCHIVE_BUCKET": "a",
            "INTAKE_SENDER_ID": "rhapsody",
            "INTAKE_API_SECRET": "k",
        }
    )
    assert legacy.senders == {"rhapsody": "k"}
    assert server.secret_variable("my-engine") == "INTAKE_API_SECRET_MY_ENGINE"

    # Fail closed: any configured sender without a key stops the service from starting.
    for name, value in {
        "RAW_BUCKET": "r",
        "ARCHIVE_BUCKET": "a",
        "INTAKE_SENDER_IDS": "rhapsody,healthshare",
        "INTAKE_API_SECRET_RHAPSODY": "k1",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("INTAKE_API_SECRET_HEALTHSHARE", raising=False)
    monkeypatch.delenv("INTAKE_API_SECRET", raising=False)
    assert server.main() == 2
    monkeypatch.delenv("INTAKE_SENDER_IDS")
    assert server.main() == 2


def test_ccda_limit_is_separate_from_hl7_limit() -> None:
    doc = base64.b64encode(
        b"<ClinicalDocument>" + b"x" * 700 * 1024 + b"</ClinicalDocument>"
    ).decode()
    ccda = _envelope(
        clinicalMessageType="CCDA", contents=[{"processedLevel": "RAW", "content": doc}]
    )
    message = server.parse_request(
        json.dumps(ccda).encode(), settings=_settings(), received_at=RECEIVED, sender="rhapsody"
    )
    assert len(message.content) > 512 * 1024  # over the HL7 limit, under the CCDA limit
    hl7 = _envelope(contents=[{"processedLevel": "RAW", "content": doc}])
    with pytest.raises(IntakeError) as raised:
        server.parse_request(
            json.dumps(hl7).encode(), settings=_settings(), received_at=RECEIVED, sender="rhapsody"
        )
    assert raised.value.status == HTTPStatus.REQUEST_ENTITY_TOO_LARGE


def test_byte_budget_queues_large_requests_and_times_out() -> None:
    async def scenario() -> None:
        budget = server.ByteBudget(100)
        assert await budget.acquire(80, timeout=0.01)
        assert not await budget.acquire(30, timeout=0.05)  # would exceed the budget

        async def release_later() -> None:
            await asyncio.sleep(0.05)
            await budget.release(80)

        releaser = asyncio.create_task(release_later())
        assert await budget.acquire(30, timeout=2)  # granted once the first request finishes
        await releaser
        await budget.release(30)
        assert await budget.acquire(500, timeout=0.01)  # oversized request runs alone
        await budget.release(500)
        assert await budget.acquire(100, timeout=0.01)

    asyncio.run(scenario())


# ---- FastAPI / Uvicorn specifics ---------------------------------------------------------


@pytest.mark.parametrize("path", ["/docs", "/redoc", "/openapi.json", "/docs/oauth2-redirect"])
def test_interactive_docs_and_schema_are_not_published(running: Any, path: str) -> None:
    port, _, _ = running
    status, _, payload = _request(port, "GET", path)
    assert status == 404
    assert payload["importStatus"]["status"] == "FAILED"


def test_wrong_method_gets_the_standard_error_body(running: Any) -> None:
    port, s3, _ = running
    status, headers, payload = _request(port, "GET", "/prism/ods/clinical-message")
    assert status == 405
    assert payload["importStatus"]["message"] == "Not allowed"
    assert headers["content-type"] == "application/json"
    assert s3.puts == []


def test_unauthenticated_large_request_is_refused_before_the_body_is_read(running: Any) -> None:
    port, s3, _ = running
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    connection.putrequest("POST", "/prism/ods/clinical-message")
    connection.putheader("Content-Length", str(100 * 1024 * 1024))
    connection.endheaders()  # headers only: the 100 MB body is never sent
    started = time.monotonic()
    response = connection.getresponse()
    assert response.status == 401
    assert response.getheader("WWW-Authenticate") == server.REALM
    assert response.getheader("Connection") == "close"
    assert time.monotonic() - started < 5
    connection.close()
    assert s3.puts == []


def test_kept_alive_connection_serves_several_requests(running: Any) -> None:
    port, s3, _ = running
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    for _ in range(3):
        connection.request(
            "POST",
            "/prism/ods/clinical-message",
            body=json.dumps(_envelope()).encode(),
            headers={"Authorization": _token("ApiKey")},
        )
        response = connection.getresponse()
        assert response.status == 200
        response.read()
    connection.close()
    assert len(s3.puts) == 9


class _StubRequest:
    def __init__(self, *chunks: bytes) -> None:
        self._chunks = chunks

    async def stream(self) -> Any:
        for chunk in self._chunks:
            yield chunk


@pytest.mark.parametrize(
    ("chunks", "declared", "message"),
    [((b"abc", b"def"), 4, "longer"), ((b"ab",), 5, "shorter")],
)
def test_body_must_match_content_length(
    chunks: tuple[bytes, ...], declared: int, message: str
) -> None:
    with pytest.raises(IntakeError) as raised:
        asyncio.run(server._read_body(_StubRequest(*chunks), declared))  # type: ignore[arg-type]
    assert raised.value.status == HTTPStatus.BAD_REQUEST
    assert message in raised.value.message
    assert asyncio.run(server._read_body(_StubRequest(b"ab", b"c"), 3)) == b"abc"  # type: ignore[arg-type]


def test_waiting_for_memory_does_not_block_other_requests() -> None:
    class SlowS3(FakeS3):
        def put_object(self, **kwargs: Any) -> dict[str, Any]:
            time.sleep(0.5)
            return super().put_object(**kwargs)

    s3 = SlowS3()
    body = json.dumps(_envelope()).encode()
    # A budget that fits only one request at a time: the second must queue, not fail.
    with _uvicorn(s3, budget_bytes=len(body) * 3) as port:
        results: list[int] = []

        def post() -> None:
            results.append(
                _request(
                    port,
                    "POST",
                    "/prism/ods/clinical-message",
                    body,
                    {"Authorization": _token("ApiKey")},
                )[0]
            )

        workers = [threading.Thread(target=post) for _ in range(2)]
        for worker in workers:
            worker.start()
        time.sleep(0.2)
        # While both POSTs are in flight (one storing, one queued), the event loop still
        # answers health checks promptly.
        started = time.monotonic()
        assert _request(port, "GET", "/healthz")[0] == 200
        assert time.monotonic() - started < 0.4
        for worker in workers:
            worker.join(timeout=10)
    assert results == [200, 200]
    assert len(s3.puts) == 6


def test_unexpected_error_returns_500_without_logging_its_message(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def explode(*_args: Any, **_kwargs: Any) -> Any:
        msg = "sensitive-detail-VER-0001"
        raise ValueError(msg)

    monkeypatch.setattr(server, "parse_request", explode)
    s3 = FakeS3()
    with caplog.at_level("INFO"), _uvicorn(s3) as port:
        status, _, payload = _request(
            port,
            "POST",
            "/prism/ods/clinical-message",
            json.dumps(_envelope()).encode(),
            {"Authorization": _token("ApiKey")},
        )
    assert status == 500
    assert payload["importStatus"]["message"] == "Internal error"
    assert "sensitive-detail" not in caplog.text
    assert '"errorType":"ValueError"' in caplog.text
    assert s3.puts == []


def test_logs_never_contain_request_content(caplog: pytest.LogCaptureFixture) -> None:
    s3 = FakeS3()
    with caplog.at_level("INFO"), _uvicorn(s3) as port:
        _request(
            port,
            "POST",
            "/prism/ods/clinical-message",
            json.dumps(_envelope()).encode(),
            {"Authorization": _token("ApiKey")},
        )
        _request(port, "POST", "/prism/ods/clinical-message", b"{}", {})
    assert '"event":"intake_accepted"' in caplog.text
    for sensitive in ("12345", "MPI-1", "MSG-1", "DOE", SECRET, "ARR_CA_ARMC_H", "/prism/ods"):
        assert sensitive not in caplog.text


# ---- Dedicated thread lanes ----------------------------------------------------------------


def _parallel_posts(port: int, count: int) -> list[tuple[int, dict[str, str]]]:
    results: list[tuple[int, dict[str, str]]] = []
    lock = threading.Lock()

    def post() -> None:
        status, headers, _ = _request(
            port,
            "POST",
            "/prism/ods/clinical-message",
            json.dumps(_envelope()).encode(),
            {"Authorization": _token("ApiKey")},
        )
        with lock:
            results.append((status, headers))

    workers = [threading.Thread(target=post) for _ in range(count)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=30)
    return results


def test_parse_lane_never_runs_more_than_its_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    active = 0
    peak = 0
    lock = threading.Lock()
    real_parse = server.parse_request

    def tracked_parse(*args: Any, **kwargs: Any) -> Any:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.2)
        with lock:
            active -= 1
        return real_parse(*args, **kwargs)

    monkeypatch.setattr(server, "parse_request", tracked_parse)
    s3 = FakeS3()
    with _uvicorn(s3, parse_concurrency=2) as port:
        results = _parallel_posts(port, 6)
    assert [status for status, _ in results] == [200] * 6  # queued, not rejected
    assert peak == 2
    assert len(s3.puts) == 18


def test_requests_waiting_too_long_for_a_thread_are_shed_with_503(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    real_parse = server.parse_request

    def slow_parse(*args: Any, **kwargs: Any) -> Any:
        time.sleep(1.0)
        return real_parse(*args, **kwargs)

    monkeypatch.setattr(server, "parse_request", slow_parse)
    s3 = FakeS3()
    with (
        caplog.at_level("INFO"),
        _uvicorn(s3, parse_concurrency=1, thread_wait_seconds=0.2) as port,
    ):
        results = _parallel_posts(port, 2)
    statuses = sorted(status for status, _ in results)
    assert statuses == [200, 503]
    shed = next(headers for status, headers in results if status == 503)
    assert shed["retry-after"] == "5"
    assert '"reason":"parse_threads_busy"' in caplog.text
    assert len(s3.puts) == 3  # only the admitted request was stored


def test_store_lane_is_separate_and_bounded() -> None:
    class SlowS3(FakeS3):
        def put_object(self, **kwargs: Any) -> dict[str, Any]:
            time.sleep(0.6)
            return super().put_object(**kwargs)

    s3 = SlowS3()
    with _uvicorn(s3, store_concurrency=1, thread_wait_seconds=0.2) as port:
        results = _parallel_posts(port, 2)
    # Parsing is not blocked by the busy store lane; the second store waits, then is shed.
    assert sorted(status for status, _ in results) == [200, 503]


def test_admission_timeout_never_interrupts_work_that_already_started() -> None:
    async def scenario() -> str:
        lane = server.ThreadLane(threads=1, wait_seconds=0.05)

        def slow() -> str:
            time.sleep(0.3)  # far longer than the admission wait
            return "done"

        return await lane.run(slow)

    assert asyncio.run(scenario()) == "done"


def test_s3_client_options_match_the_store_lane() -> None:
    options = server.s3_client_options(24)
    assert options["max_pool_connections"] == 24
    assert options["retries"] == {"mode": "standard", "max_attempts": 3}
    assert (options["connect_timeout"], options["read_timeout"]) == (5, 30)


def test_thread_settings_come_from_the_environment() -> None:
    base = {"RAW_BUCKET": "r", "ARCHIVE_BUCKET": "a", "INTAKE_SENDER_IDS": "rhapsody"}
    defaults = server.settings_from_environment(base)
    assert (defaults.parse_concurrency, defaults.store_concurrency) == (3, 16)
    tuned = server.settings_from_environment(
        {**base, "PARSE_CONCURRENCY": "6", "STORE_CONCURRENCY": "32"}
    )
    assert (tuned.parse_concurrency, tuned.store_concurrency) == (6, 32)
