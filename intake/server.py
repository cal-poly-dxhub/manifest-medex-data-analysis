"""Accept Prism Clinical Message Intake requests and hand the message to the S3 pipeline.

Senders (an integration engine such as Rhapsody) keep posting the same JSON they sent to
Prism (``POST /prism/ods/clinical-message``): an envelope of message metadata plus one or
more base64-encoded HL7 v2 / CCDA ``contents``. For each request this service:

1. authenticates the sender (``Authorization: ApiKey base64(id:secret)`` or ``Basic``);
2. validates the envelope and decodes one content entry: PROCESSED if present, else RAW;
3. archives the exact request body (gzip) in the private archive bucket;
4. writes the envelope (without the content) as a KMS-encrypted sidecar under
   ``envelopes/...``, then the decoded message under ``incoming/...``. The message object
   carries the sidecar's version id, so the worker merges exactly that envelope;
5. answers 200 with Prism's ``importStatus`` only after S3 confirmed every write.

HTTP layer: FastAPI on Uvicorn (``create_app``). The validation and storage functions below
it are framework-independent and run in a worker thread so large payloads never block the
event loop.

Network exposure: the service listens on all interfaces *inside its task*. The task has no
public IP and its security group admits only the internal load balancer, which itself admits
only the configured sender networks over HTTPS. Logs never contain request bodies, envelope
fields, or credentials.

Authentication note: the per-sender API keys are a deliberate, documented decision made at the
customer's request so existing Prism senders need no change. Mutual TLS is the recommended
upgrade. Without a configured key the service rejects every request (fail closed).
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import functools
import gzip
import hashlib
import hmac
import json
import logging
import os
import re
import sys
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Any, Protocol, TypeVar

import anyio
import anyio.to_thread
from fastapi import FastAPI, Request, Response
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import ClientDisconnect

LOGGER = logging.getLogger("clinical_message_intake")
INTAKE_PATHS = frozenset({"/prism/ods/clinical-message", "/clinical-message"})
STATUS_PATHS = frozenset({"/prism/ods/status", "/status"})
HEALTH_PATH = "/healthz"
MAX_OBJECT_BYTES_DEFAULT = 50 * 1024 * 1024
MESSAGE_TYPES = {"HL7V2": ("hl7", "hl7"), "CCDA": ("ccda", "xml")}
REQUIRED_FIELDS = (
    "sourceMessageId",
    "messageDate",
    "clinicalMessageType",
    "sourceFacilityId",
    "patientId",
    "patientIdAa",
)
OPTIONAL_DATE_FIELDS = ("sourceLastUpdatedTime",)
_SAFE_SEGMENT = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_WHITESPACE = re.compile(rb"\s+")
REALM = 'ApiKey realm="clinical-message-intake"'
# How long a request may wait for a free parse or store thread before it is shed with 503,
# matching the memory budget's wait.
THREAD_WAIT_SECONDS = 30.0
_T = TypeVar("_T")


class S3Writer(Protocol):
    """Minimal S3 operations the intake service needs."""

    def put_object(self, **kwargs: Any) -> dict[str, Any]: ...


class IntakeError(Exception):
    """A request rejected with an HTTP status and a non-sensitive message."""

    def __init__(self, status: HTTPStatus, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


@dataclass(frozen=True)
class IntakeSettings:
    raw_bucket: str
    archive_bucket: str
    # Sender id -> API key secret. Each configured sender has its own key.
    senders: Mapping[str, str]
    max_request_bytes: int
    max_hl7_object_bytes: int = MAX_OBJECT_BYTES_DEFAULT
    max_ccda_object_bytes: int = MAX_OBJECT_BYTES_DEFAULT
    # Threads for validation and decoding (pure Python, holds the GIL): about 3 per vCPU.
    parse_concurrency: int = 3
    # Threads for the S3 writes (network waits release the GIL); the S3 connection pool
    # is sized to match.
    store_concurrency: int = 16
    thread_wait_seconds: float = THREAD_WAIT_SECONDS


class OverloadedError(Exception):
    """No worker thread became free within the wait limit; the request is shed with 503."""


class ThreadLane:
    """A dedicated, bounded set of worker threads for one kind of blocking work.

    Separate lanes keep a burst of large decodes from starving the S3 writes (and the other
    way round). A request waits at most ``wait_seconds`` for a free thread, then is shed.
    The wait covers only admission: once work has started it always runs to completion,
    so a request is never reported as failed after its writes succeeded.
    """

    def __init__(self, threads: int, wait_seconds: float) -> None:
        self.threads = threads
        self.wait_seconds = wait_seconds
        self._admission = anyio.CapacityLimiter(threads)
        # Admission already bounds concurrency; this limiter only has to never block.
        self._runner = anyio.CapacityLimiter(threads)

    async def run(self, function: Callable[..., _T], *args: Any, **kwargs: Any) -> _T:
        try:
            async with asyncio.timeout(self.wait_seconds):
                await self._admission.acquire()
        except TimeoutError:
            raise OverloadedError from None
        try:
            return await anyio.to_thread.run_sync(
                functools.partial(function, *args, **kwargs), limiter=self._runner
            )
        finally:
            self._admission.release()


def s3_client_options(store_concurrency: int) -> dict[str, Any]:
    """botocore.config.Config options matched to the store lane."""
    return {
        # One pooled connection per store thread, so no thread opens and discards its own.
        "max_pool_connections": store_concurrency,
        "retries": {"mode": "standard", "max_attempts": 3},
        "connect_timeout": 5,
        "read_timeout": 30,
    }


class ByteBudget:
    """Bound the total request bytes held in memory across concurrent requests.

    A count of requests is not enough when sizes range from kilobytes to 150 MB: a few
    large CCDs at once must queue instead of exhausting the task's memory. Used from the
    event loop, so waiting never blocks other requests.
    """

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self._available = capacity
        self._condition = asyncio.Condition()

    async def acquire(self, amount: int, timeout: float) -> bool:
        # A request bigger than the whole budget still runs, but only on its own.
        amount = min(amount, self.capacity)
        try:
            async with asyncio.timeout(timeout), self._condition:
                await self._condition.wait_for(lambda: self._available >= amount)
                self._available -= amount
                return True
        except TimeoutError:
            return False

    async def release(self, amount: int) -> None:
        async with self._condition:
            self._available = min(self.capacity, self._available + min(amount, self.capacity))
            self._condition.notify_all()


@dataclass(frozen=True)
class AcceptedMessage:
    raw_key: str
    envelope_key: str
    content: bytes
    content_index: int
    envelope: dict[str, Any]
    message_ref: str


def authenticate(header: str | None, settings: IntakeSettings) -> str | None:
    """Return the sender id for a valid ApiKey/Basic credential, else None.

    Every configured sender is compared in constant time, so response timing reveals neither
    which sender ids exist nor how much of a secret matched. A sender with an empty secret
    never authenticates.
    """
    if not header or not settings.senders:
        return None
    scheme, _, token = header.strip().partition(" ")
    if scheme.lower() not in ("apikey", "basic") or not token:
        return None
    try:
        decoded = base64.b64decode(token.strip(), validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError):
        return None
    sender, separator, secret = decoded.partition(":")
    if not separator:
        return None
    matched: str | None = None
    for sender_id, sender_secret in settings.senders.items():
        sender_ok = hmac.compare_digest(sender.encode(), sender_id.encode())
        secret_ok = hmac.compare_digest(secret.encode(), sender_secret.encode())
        if sender_ok and secret_ok and sender_secret:
            matched = sender_id
    return matched


def _require_string(envelope: dict[str, Any], name: str) -> str:
    value = envelope.get(name)
    if not isinstance(value, str) or not value.strip():
        raise IntakeError(HTTPStatus.BAD_REQUEST, f"Missing or empty required field: {name}")
    return value.strip()


def _parse_datetime(value: str, name: str) -> datetime:
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise IntakeError(HTTPStatus.BAD_REQUEST, f"{name} must be an ISO 8601 date-time") from None


def _segment(value: str) -> str:
    """Use a value in an S3 key as-is when it is safe, otherwise a stable hash of it."""
    if _SAFE_SEGMENT.fullmatch(value):
        return value
    return "x-" + hashlib.sha256(value.encode()).hexdigest()[:32]


def _choose_content(contents: object) -> tuple[int, dict[str, Any]]:
    """Return the entry to ingest: the first PROCESSED entry, else the first RAW entry.

    Every entry must have a valid processedLevel, but only the chosen one is decoded and
    ingested; the rest stay in the request archive. Either level goes through the same
    pipeline.
    """
    if not isinstance(contents, list) or not contents:
        raise IntakeError(HTTPStatus.BAD_REQUEST, "contents must be a non-empty array")
    candidates: dict[str, tuple[int, dict[str, Any]]] = {}
    for index, item in enumerate(contents):
        if not isinstance(item, dict):
            raise IntakeError(HTTPStatus.BAD_REQUEST, "contents entries must be objects")
        level = item.get("processedLevel")
        if level not in ("RAW", "PROCESSED"):
            raise IntakeError(
                HTTPStatus.BAD_REQUEST, "contents[].processedLevel must be RAW or PROCESSED"
            )
        candidates.setdefault(level, (index, item))
    for preferred in ("PROCESSED", "RAW"):
        if preferred in candidates:
            return candidates[preferred]
    raise IntakeError(HTTPStatus.BAD_REQUEST, "contents must include a RAW or PROCESSED entry")


def _decode_content(item: dict[str, Any], max_bytes: int) -> bytes:
    encoded = item.get("content")
    if not isinstance(encoded, str) or not encoded:
        raise IntakeError(HTTPStatus.BAD_REQUEST, "contents[].content must be base64 text")
    # MIME-style line breaks are common in base64 payloads; strip whitespace, then decode
    # strictly so non-base64 input is rejected instead of silently truncated.
    compact = _WHITESPACE.sub(b"", encoded.encode("ascii", errors="replace"))
    if len(compact) * 3 // 4 > max_bytes:
        raise IntakeError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "Decoded content is too large")
    try:
        content = base64.b64decode(compact, validate=True)
    except (binascii.Error, ValueError):
        raise IntakeError(
            HTTPStatus.BAD_REQUEST, "contents[].content is not valid base64"
        ) from None
    if not content:
        raise IntakeError(HTTPStatus.BAD_REQUEST, "contents[].content is empty")
    return content


def parse_request(
    body: bytes, *, settings: IntakeSettings, received_at: datetime, sender: str
) -> AcceptedMessage:
    """Validate one intake request and return what to store; raise IntakeError otherwise."""
    try:
        envelope = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise IntakeError(HTTPStatus.BAD_REQUEST, "Request body is not valid JSON") from None
    if not isinstance(envelope, dict):
        raise IntakeError(HTTPStatus.BAD_REQUEST, "Request body must be a JSON object")
    values = {name: _require_string(envelope, name) for name in REQUIRED_FIELDS}
    message_type = values["clinicalMessageType"].upper()
    if message_type not in MESSAGE_TYPES:
        raise IntakeError(HTTPStatus.BAD_REQUEST, "clinicalMessageType must be HL7V2 or CCDA")
    message_date = _parse_datetime(values["messageDate"], "messageDate")
    for name in OPTIONAL_DATE_FIELDS:
        optional = envelope.get(name)
        if optional not in (None, ""):
            if not isinstance(optional, str):
                raise IntakeError(HTTPStatus.BAD_REQUEST, f"{name} must be a string")
            _parse_datetime(optional, name)
    other = envelope.get("otherAttributes")
    if other is not None and not isinstance(other, dict):
        raise IntakeError(HTTPStatus.BAD_REQUEST, "otherAttributes must be a JSON object")

    index, item = _choose_content(envelope.get("contents"))
    lane, extension = MESSAGE_TYPES[message_type]
    limit = settings.max_ccda_object_bytes if lane == "ccda" else settings.max_hl7_object_bytes
    content = _decode_content(item, limit)
    # Keys derive only from stable envelope values, so a re-sent message (same facility,
    # message date, and sourceMessageId) overwrites the same objects: Prism's update semantics.
    relative = (
        f"{lane}/participant={_segment(values['sourceFacilityId'])}/"
        f"{message_date:%Y/%m/%d}/{_segment(values['sourceMessageId'])}"
    )
    sidecar = {key: value for key, value in envelope.items() if key != "contents"}
    sidecar["clinicalMessageType"] = message_type
    sidecar["contents"] = [
        {k: v for k, v in entry.items() if k != "content"}
        for entry in envelope["contents"]
        if isinstance(entry, dict)
    ]
    sidecar["selectedContentIndex"] = index
    sidecar["selectedProcessedLevel"] = item["processedLevel"]
    sidecar["intakeReceivedAt"] = received_at.isoformat().replace("+00:00", "Z")
    sidecar["intakeSender"] = sender
    return AcceptedMessage(
        raw_key=f"incoming/{relative}.{extension}",
        envelope_key=f"envelopes/{relative}.json",
        content=content,
        content_index=index,
        envelope=sidecar,
        message_ref=hashlib.sha256(values["sourceMessageId"].encode()).hexdigest()[:16],
    )


def store(
    s3: S3Writer,
    body: bytes,
    message: AcceptedMessage,
    *,
    settings: IntakeSettings,
    received_at: datetime,
    request_id: str,
    sender: str,
) -> None:
    """Archive the request, write the envelope sidecar, then the message (order matters)."""
    s3.put_object(
        Bucket=settings.archive_bucket,
        Key=f"requests/{received_at:%Y/%m/%d}/{request_id}.json.gz",
        Body=gzip.compress(body),
        ContentType="application/gzip",
    )
    sidecar = s3.put_object(
        Bucket=settings.raw_bucket,
        Key=message.envelope_key,
        Body=json.dumps(message.envelope, separators=(",", ":"), sort_keys=True).encode(),
        ContentType="application/json",
    )
    metadata = {"intake-sender": sender}
    if sidecar.get("VersionId"):
        metadata["envelope-version-id"] = str(sidecar["VersionId"])
    else:
        metadata["envelope-key-only"] = "true"
    s3.put_object(
        Bucket=settings.raw_bucket,
        Key=message.raw_key,
        Body=message.content,
        Metadata=metadata,
    )


def _log(event: str, **fields: Any) -> None:
    LOGGER.info(json.dumps({"event": event, **fields}, separators=(",", ":"), sort_keys=True))


def _response_body(status: str, message: str, *, index: int = 0, request_id: str = "") -> bytes:
    payload = {
        "importStatus": {
            "contentIndex": index,
            "status": status,
            "message": message,
            "Id": request_id,
        }
    }
    return json.dumps(payload, separators=(",", ":")).encode()


def _json(status: HTTPStatus, body: bytes, *, headers: dict[str, str] | None = None) -> Response:
    return Response(
        content=body,
        status_code=int(status),
        media_type="application/json",
        headers={"Cache-Control": "no-store", **(headers or {})},
    )


def _overloaded(lane: str, length: int, sender: str) -> Response:
    _log("intake_rejected", status=503, reason=f"{lane}_threads_busy", bytes=length, sender=sender)
    return _json(
        HTTPStatus.SERVICE_UNAVAILABLE,
        _response_body("FAILED", "Busy, retry later"),
        headers={"Retry-After": "5"},
    )


def _reject(status: HTTPStatus, message: str, *, close: bool = False) -> Response:
    headers = {"WWW-Authenticate": REALM} if status == HTTPStatus.UNAUTHORIZED else {}
    if close:
        # The body was not read; close so leftover bytes cannot be parsed as a request.
        headers["Connection"] = "close"
    return _json(status, _response_body("FAILED", message), headers=headers)


async def _read_body(request: Request, length: int) -> bytes:
    """Read exactly the declared body, never more than ``length`` bytes into memory."""
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > length:
            raise IntakeError(HTTPStatus.BAD_REQUEST, "Request body is longer than Content-Length")
        chunks.append(chunk)
    if total != length:
        raise IntakeError(HTTPStatus.BAD_REQUEST, "Request body is shorter than Content-Length")
    return b"".join(chunks)


def create_app(settings: IntakeSettings, s3: S3Writer, budget: ByteBudget) -> FastAPI:
    """Build the intake API. Interactive docs and the OpenAPI schema are not published."""
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    parse_lane = ThreadLane(settings.parse_concurrency, settings.thread_wait_seconds)
    store_lane = ThreadLane(settings.store_concurrency, settings.thread_wait_seconds)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_request: Request, error: StarletteHTTPException) -> Response:
        # Unknown paths and methods get the same importStatus shape as every other error.
        message = "Not found" if error.status_code == HTTPStatus.NOT_FOUND else "Not allowed"
        return _reject(HTTPStatus(error.status_code), message, close=True)

    async def health() -> Response:
        # Load-balancer health check: unauthenticated, reveals nothing.
        return _json(HTTPStatus.OK, b'{"status":"ok"}')

    async def status(request: Request) -> Response:
        if authenticate(request.headers.get("authorization"), settings) is None:
            return _reject(HTTPStatus.UNAUTHORIZED, "Authentication required")
        return _json(HTTPStatus.OK, b'{"status":"ok"}')

    async def clinical_message(request: Request) -> Response:
        started = time.monotonic()
        # Authenticate before reading the body, so unauthenticated callers cannot make the
        # service buffer large payloads.
        sender = authenticate(request.headers.get("authorization"), settings)
        if sender is None:
            _log("intake_rejected", status=401, reason="authentication")
            return _reject(HTTPStatus.UNAUTHORIZED, "Authentication required", close=True)
        length_header = request.headers.get("content-length")
        if length_header is None or not length_header.isdigit():
            return _reject(HTTPStatus.LENGTH_REQUIRED, "Content-Length is required", close=True)
        length = int(length_header)
        if length > settings.max_request_bytes:
            _log("intake_rejected", status=413, bytes=length, sender=sender)
            return _reject(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "Request is too large", close=True)
        # Parsing, decoding, and archiving hold about three copies of the body at once.
        reserved = length * 3
        if not await budget.acquire(reserved, timeout=30):
            return _reject(HTTPStatus.SERVICE_UNAVAILABLE, "Busy, retry later", close=True)
        try:
            return await _handle_message(request, sender, length, started)
        except ClientDisconnect:
            _log("intake_client_disconnected", bytes=length, sender=sender)
            return _reject(HTTPStatus.BAD_REQUEST, "Client disconnected", close=True)
        except Exception as error:  # never let a traceback carry request data
            _log("intake_failed", errorType=type(error).__name__, sender=sender)
            return _reject(HTTPStatus.INTERNAL_SERVER_ERROR, "Internal error", close=True)
        finally:
            await budget.release(reserved)

    async def _handle_message(
        request: Request, sender: str, length: int, started: float
    ) -> Response:
        try:
            body = await _read_body(request, length)
        except IntakeError as error:
            _log("intake_rejected", status=int(error.status), bytes=length, sender=sender)
            return _reject(error.status, error.message, close=True)
        received_at = datetime.now(UTC)
        request_id = str(uuid.uuid4())
        try:
            # Decoding a large payload is CPU work; keep it off the event loop.
            message = await parse_lane.run(
                parse_request, body, settings=settings, received_at=received_at, sender=sender
            )
        except IntakeError as error:
            _log("intake_rejected", status=int(error.status), bytes=length, sender=sender)
            return _reject(error.status, error.message)
        except OverloadedError:
            return _overloaded("parse", length, sender)
        try:
            await store_lane.run(
                store,
                s3,
                body,
                message,
                settings=settings,
                received_at=received_at,
                request_id=request_id,
                sender=sender,
            )
        except OverloadedError:
            return _overloaded("store", length, sender)
        except Exception as error:  # any storage failure is retryable
            # Storage failures are retryable by the sender; nothing was acknowledged.
            _log(
                "intake_store_failed",
                errorType=type(error).__name__,
                messageRef=message.message_ref,
            )
            return _json(
                HTTPStatus.SERVICE_UNAVAILABLE,
                _response_body("FAILED", "Temporarily unable to store the message"),
                headers={"Retry-After": "5"},
            )
        _log(
            "intake_accepted",
            bytes=length,
            durationMs=int((time.monotonic() - started) * 1000),
            messageRef=message.message_ref,
            sender=sender,
            status=200,
        )
        return _json(
            HTTPStatus.OK,
            _response_body("SUCCESS", "", index=message.content_index, request_id=request_id),
        )

    app.add_api_route(HEALTH_PATH, health, methods=["GET"])
    for path in sorted(STATUS_PATHS):
        app.add_api_route(path, status, methods=["GET"])
    for path in sorted(INTAKE_PATHS):
        app.add_api_route(path, clinical_message, methods=["POST"])
    return app


def secret_variable(sender_id: str) -> str:
    """Environment variable that carries one sender's API key (e.g. INTAKE_API_SECRET_RHAPSODY)."""
    return "INTAKE_API_SECRET_" + sender_id.upper().replace("-", "_")


def sender_ids_from_environment(environ: Mapping[str, str]) -> tuple[str, ...]:
    raw = environ.get("INTAKE_SENDER_IDS") or environ.get("INTAKE_SENDER_ID", "")
    return tuple(dict.fromkeys(item.strip() for item in raw.split(",") if item.strip()))


def settings_from_environment(environ: Mapping[str, str]) -> IntakeSettings:
    sender_ids = sender_ids_from_environment(environ)
    senders = {sender_id: environ.get(secret_variable(sender_id), "") for sender_id in sender_ids}
    # Single-sender deployments from earlier versions inject the key as INTAKE_API_SECRET.
    if len(sender_ids) == 1 and not senders[sender_ids[0]]:
        senders[sender_ids[0]] = environ.get("INTAKE_API_SECRET", "")
    return IntakeSettings(
        raw_bucket=environ["RAW_BUCKET"],
        archive_bucket=environ["ARCHIVE_BUCKET"],
        senders=senders,
        max_request_bytes=int(environ.get("MAX_REQUEST_BYTES", str(150 * 1024 * 1024))),
        max_hl7_object_bytes=int(
            environ.get("MAX_HL7_OBJECT_BYTES", str(MAX_OBJECT_BYTES_DEFAULT))
        ),
        max_ccda_object_bytes=int(
            environ.get("MAX_CCDA_OBJECT_BYTES", str(MAX_OBJECT_BYTES_DEFAULT))
        ),
        parse_concurrency=max(1, int(environ.get("PARSE_CONCURRENCY", "3"))),
        store_concurrency=max(1, int(environ.get("STORE_CONCURRENCY", "16"))),
    )


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = settings_from_environment(dict(os.environ))
    missing = [sender for sender, secret in settings.senders.items() if not secret]
    if not settings.senders or missing:
        # Fail closed: a sender without a key could never authenticate, so a missing key is
        # a deployment error. Refuse to start rather than run with a partial sender list.
        _log("intake_config_invalid", reason="sender API key not set", senders=missing)
        return 2
    import boto3  # type: ignore[import-not-found]
    import uvicorn
    from botocore.config import Config  # type: ignore[import-not-found]

    s3 = boto3.client("s3", config=Config(**s3_client_options(settings.store_concurrency)))
    budget = ByteBudget(int(os.environ.get("MAX_INFLIGHT_BYTES", str(1024 * 1024 * 1024))))
    app = create_app(settings, s3, budget)
    _log(
        "intake_started",
        senders=sorted(settings.senders),
        parseThreads=settings.parse_concurrency,
        storeThreads=settings.store_concurrency,
    )
    uvicorn.run(
        app,
        # Loopback unless the deployment says otherwise. The ECS task sets 0.0.0.0, which is
        # confined to the task's own network namespace: the task has no public IP and its
        # security group admits only the internal load balancer.
        host=os.environ.get("BIND_ADDRESS", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8080")),
        # Request lines and paths stay out of the logs; _log records non-sensitive events.
        access_log=False,
        server_header=False,
        proxy_headers=False,
        # Longer than the load balancer's 300 s idle timeout, so the target never closes a
        # kept-alive connection first (which the load balancer would report as a 502).
        timeout_keep_alive=310,
        # ECS stops the task 60 s after SIGTERM; finish in-flight requests before that.
        timeout_graceful_shutdown=50,
        lifespan="off",
        log_config=None,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
