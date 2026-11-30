"""Create deterministic OpenSearch indexes and write parsed clinical documents."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import quote, unquote

BULK_REQUEST_FAILED = "OpenSearch bulk request failed"
BULK_COUNT_MISMATCH = "OpenSearch bulk response item count did not match request"
DOCUMENT_REJECTED = "OpenSearch rejected an indexed document"
INDEX_CREATE_FAILED = "OpenSearch index creation failed"
INDEX_LOOKUP_FAILED = "OpenSearch index lookup failed"
INDEX_MISSING = "OpenSearch index does not exist; ingest a document of this format first"
CREDENTIALS_UNAVAILABLE = "AWS credentials are unavailable for OpenSearch signing"
INVALID_ENDPOINT = "OpenSearch endpoint must use HTTPS"
UNSUPPORTED_SOURCE_FORMAT = "Parsed document source format is unsupported"
MAX_BULK_BYTES_DEFAULT = 5 * 1024 * 1024

_ALLOWED_BACKEND_ERROR_TYPES = frozenset(
    {
        "authorization_exception",
        "cluster_block_exception",
        "forbidden_exception",
        "illegal_argument_exception",
        "index_not_found_exception",
        "mapper_parsing_exception",
        "parse_exception",
        "rejected_execution_exception",
        "resource_already_exists_exception",
        "security_exception",
        "too_many_requests_exception",
        "validation_exception",
        "x_content_parse_exception",
    }
)

LOGGER = logging.getLogger(__name__)

# ---- Prism top-level fields --------------------------------------------------------------
# Field names and types follow the customer's Prism index export (August 24 Kibana field
# list). Declared explicitly so both indexes use Prism's types instead of each index's
# dynamic default (keyword for HL7, text + keyword for CCDA).
_KEYWORD: dict[str, Any] = {"type": "keyword", "ignore_above": 2048}
_TEXT_KEYWORD: dict[str, Any] = {
    "type": "text",
    "fields": {"keyword": {"type": "keyword", "ignore_above": 2048}},
}
_DATE: dict[str, Any] = {"type": "date"}


def _object(**properties: dict[str, Any]) -> dict[str, Any]:
    return {"properties": properties}


def _keywords(*names: str) -> dict[str, Any]:
    return _object(**dict.fromkeys(names, _KEYWORD))


def _other(entry: dict[str, Any]) -> dict[str, Any]:
    return _object(count={"type": "long"}, entry=entry)


_IDENTIFIER = _keywords("id", "idAuthority", "idFacility")
_ADDRESS = _keywords("streetAddress", "city", "county", "state", "zip", "country", "use")
_PHONE = _keywords("phoneNumber", "use")
_NAME = _keywords("firstName", "middleName", "lastName", "prefix", "suffix", "fullName")
_AUTHOR = _object(
    effectiveDate=_object(value=_DATE, text=_KEYWORD, resolution=_KEYWORD),
    identifier=_IDENTIFIER,
    identifierOther=_other(_IDENTIFIER),
    code=_object(
        code=_TEXT_KEYWORD,
        codeSystem=_TEXT_KEYWORD,
        codeSystemName=_TEXT_KEYWORD,
        description=_KEYWORD,
    ),
    address=_ADDRESS,
    phone=_PHONE,
    phoneOther=_other(_PHONE),
    name=_NAME,
    nameOther=_other(_NAME),
    deviceManufacturerModel=_KEYWORD,
    deviceSoftware=_KEYWORD,
    organization=_object(
        name=_KEYWORD,
        identifier=_IDENTIFIER,
        identifierOther=_other(_IDENTIFIER),
        address=_ADDRESS,
        telecom=_PHONE,
        telecomOther=_other(_PHONE),
    ),
)
PRISM_COMMON_PROPERTIES: dict[str, Any] = {
    **dict.fromkeys(
        (
            "patientId",
            "patientIdAa",
            "patientMpiId",
            "patientMpiId_old",
            "sourceFacility",
            "sourceMessageId",
            "sendingApplication",
            "messageProcessedLevel",
            "resultType",
            "sha256",
            "messageStatus",
            "sourceMessageType",
        ),
        _KEYWORD,
    ),
    "messageEventType": _TEXT_KEYWORD,
    "patientFullId": _TEXT_KEYWORD,
    **dict.fromkeys(
        (
            "createdTime",
            "updatedTime",
            "clinicalTime",
            "messageReceivedDate",
            "sourceLastUpdatedTime",
        ),
        _DATE,
    ),
}
PRISM_CCDA_PROPERTIES: dict[str, Any] = {
    "messageTime": _DATE,
    "timeZoneId": _KEYWORD,
    "chiefComplaint": _KEYWORD,
    "reasonForVisit": _KEYWORD,
    "author": _AUTHOR,
    "authorOther": _AUTHOR,
}

# The customer-backed projection can produce ~6,700 distinct object and leaf paths.
INDEX_TOTAL_FIELDS_LIMIT = 10_000

# HL7 values are exact codes/identifiers, so dynamic strings remain keywords.
HL7_INDEX_MAPPING: dict[str, Any] = {
    "settings": {"index.mapping.total_fields.limit": INDEX_TOTAL_FIELDS_LIMIT},
    "mappings": {
        "dynamic_templates": [
            {
                "strings_as_keywords": {
                    "match_mapping_type": "string",
                    "mapping": {"type": "keyword", "ignore_above": 2048},
                }
            }
        ],
        "properties": {
            "documentId": {"type": "keyword"},
            "parserVersion": {"type": "keyword"},
            "sourceFormat": {"type": "keyword"},
            "sourceFacilityId": {"type": "keyword"},
            "participantId": {"type": "keyword"},
            "messageType": {"type": "keyword"},
            "triggerEvent": {"type": "keyword"},
            "messageControlId": {"type": "keyword"},
            "messageTime": {"type": "date"},
            "ingestTime": {"type": "date"},
            # Written by the reindexer on reingestion. Declared here so a reingest never
            # triggers a dynamic mapping update, which the reindexer's role (WriteDocument
            # only, no UpdateIndex) is not permitted to perform.
            "originalIngestTime": {"type": "date"},
            "rawObject": {"type": "object", "enabled": False},
            **PRISM_COMMON_PROPERTIES,
        },
    },
}

# CCDA supports free-text search while retaining keyword subfields for exact dashboard rules.
CCDA_INDEX_MAPPING: dict[str, Any] = {
    "settings": {"index.mapping.total_fields.limit": INDEX_TOTAL_FIELDS_LIMIT},
    "mappings": {
        "dynamic_templates": [
            {
                "strings_with_keyword": {
                    "match_mapping_type": "string",
                    "mapping": {
                        "type": "text",
                        "fields": {"keyword": {"type": "keyword", "ignore_above": 2048}},
                    },
                }
            }
        ],
        "properties": {
            "documentId": {"type": "keyword"},
            "parserVersion": {"type": "keyword"},
            "sourceFormat": {"type": "keyword"},
            "sourceFacilityId": {"type": "keyword"},
            "participantId": {"type": "keyword"},
            "documentTime": {"type": "date"},
            "ingestTime": {"type": "date"},
            "originalIngestTime": {"type": "date"},
            "rawObject": {"type": "object", "enabled": False},
            **PRISM_COMMON_PROPERTIES,
            **PRISM_CCDA_PROPERTIES,
        },
    },
}


class IndexingError(RuntimeError):
    """Sanitized indexing failure with bounded non-clinical telemetry."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        backend_error_type: object = None,
    ) -> None:
        super().__init__(message)
        self.http_status = http_status
        self.backend_error_type = _safe_backend_error_type(backend_error_type)


class SearchTransport(Protocol):
    """HTTP transport contract used by index management and bulk writes."""

    def request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, Any]]: ...


@dataclass(frozen=True)
class _IndexedDocument:
    document_id: str
    document: dict[str, Any]


def index_documents(
    documents: list[dict[str, Any]],
    transport: SearchTransport,
    *,
    create_index: bool = True,
) -> None:
    """Convergently index one source object's documents using deterministic IDs.

    ``create_index=False`` requires the target index to already exist and raises a
    sanitized ``IndexingError`` otherwise. Use it for callers that hold only
    ``aoss:WriteDocument`` (the reindexer): a parsed document can only exist if the
    ingestion path already created its index, so a missing index is a real fault to
    surface, not something to repair with a possibly-stale mapping.
    """
    if not documents:
        raise IndexingError(BULK_COUNT_MISMATCH)
    # A source batch is homogeneous; validate every document against the first format.
    index_name, mapping = _index_configuration(documents[0])
    indexed = [_indexed_document(document, documents[0]["sourceFormat"]) for document in documents]
    if create_index:
        _ensure_index(transport, index_name, mapping)
    else:
        _require_index(transport, index_name)
    max_bulk_bytes = int(os.getenv("MAX_BULK_BYTES", str(MAX_BULK_BYTES_DEFAULT)))
    for chunk in _bulk_chunks(index_name, indexed, max_bulk_bytes):
        status, response = transport.request("POST", "/_bulk", _bulk_body(index_name, chunk))
        items = _validated_bulk_items(status, response, len(chunk))
        for response_item in items:
            result: dict[str, Any] = next(iter(response_item.values()), {})
            item_status = int(result.get("status", 500))
            if item_status < 200 or item_status >= 300:
                raise IndexingError(
                    DOCUMENT_REJECTED,
                    http_status=item_status,
                    backend_error_type=_response_error_type(result),
                )


def _indexed_document(document: dict[str, Any], expected_format: object) -> _IndexedDocument:
    if document.get("sourceFormat") != expected_format:
        raise IndexingError(UNSUPPORTED_SOURCE_FORMAT)
    document_id = document.get("documentId")
    if not isinstance(document_id, str) or not document_id:
        raise IndexingError(BULK_COUNT_MISMATCH)
    return _IndexedDocument(document_id=document_id, document=document)


def _index_configuration(document: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    if document.get("sourceFormat") == "hl7-v2":
        return os.getenv("OPENSEARCH_HL7_INDEX", "hl7-messages-v1"), HL7_INDEX_MAPPING
    if document.get("sourceFormat") == "ccda":
        return os.getenv("OPENSEARCH_CCDA_INDEX", "ccda-documents-v1"), CCDA_INDEX_MAPPING
    raise IndexingError(UNSUPPORTED_SOURCE_FORMAT)


def _ensure_index(
    transport: SearchTransport,
    index_name: str,
    mapping: dict[str, Any],
) -> None:
    index_path = f"/{quote(index_name, safe='')}"
    status, response = transport.request("HEAD", index_path)
    if status == 404:
        create_status, create_response = transport.request(
            "PUT",
            index_path,
            json.dumps(mapping, separators=(",", ":")).encode(),
        )
        error_type = _response_error_type(create_response)
        # Concurrent cold starts may both observe 404; the losing create is still successful.
        if create_status not in {200, 201} and error_type != "resource_already_exists_exception":
            raise IndexingError(
                INDEX_CREATE_FAILED,
                http_status=create_status,
                backend_error_type=error_type,
            )
    elif status < 200 or status >= 300:
        raise IndexingError(
            INDEX_LOOKUP_FAILED,
            http_status=status,
            backend_error_type=_response_error_type(response),
        )
    elif index_name not in _MAPPINGS_CHECKED:
        _add_missing_properties(transport, index_name, mapping["mappings"]["properties"])
    _MAPPINGS_CHECKED.add(index_name)


# Indexes whose mapping this process already brought up to date (once per process).
_MAPPINGS_CHECKED: set[str] = set()


def _add_missing_properties(
    transport: SearchTransport, index_name: str, declared: dict[str, Any]
) -> None:
    """Add declared top-level fields an older index lacks, without touching existing ones.

    Indexes created by an earlier version only have that version's explicit mappings.
    Adding new properties is allowed on a live index; changing an existing field's type is
    not, so fields already present (explicitly or dynamically) are left as they are. A
    failure here only means new fields fall back to dynamic mapping, so it never blocks
    ingestion.
    """
    index_path = f"/{quote(index_name, safe='')}/_mapping"
    status, response = transport.request("GET", index_path)
    if status < 200 or status >= 300:
        _log_mapping_issue(index_name, "lookup", status, response)
        return
    current: dict[str, Any] = (
        next(iter(response.values()), {}) if isinstance(response, dict) else {}
    )
    existing = set((current.get("mappings") or {}).get("properties") or {})
    missing = {name: value for name, value in declared.items() if name not in existing}
    if not missing:
        return
    status, response = transport.request(
        "PUT", index_path, json.dumps({"properties": missing}, separators=(",", ":")).encode()
    )
    if status < 200 or status >= 300:
        _log_mapping_issue(index_name, "update", status, response)
        return
    LOGGER.info(
        json.dumps(
            {"event": "index_mapping_extended", "index": index_name, "fields": len(missing)},
            separators=(",", ":"),
            sort_keys=True,
        )
    )


def _log_mapping_issue(index_name: str, step: str, status: int, response: object) -> None:
    LOGGER.warning(
        json.dumps(
            {
                "event": "index_mapping_update_skipped",
                "index": index_name,
                "step": step,
                "httpStatus": status,
                "backendErrorType": _response_error_type(response)
                if isinstance(response, dict)
                else None,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
    )


def _require_index(transport: SearchTransport, index_name: str) -> None:
    """Fail clearly when the target index does not exist instead of attempting to create it."""
    index_path = f"/{quote(index_name, safe='')}"
    status, response = transport.request("HEAD", index_path)
    if status == 404:
        raise IndexingError(INDEX_MISSING, http_status=status)
    if status < 200 or status >= 300:
        raise IndexingError(
            INDEX_LOOKUP_FAILED,
            http_status=status,
            backend_error_type=_response_error_type(response),
        )


def _bulk_chunks(
    index_name: str,
    documents: list[_IndexedDocument],
    max_bytes: int,
) -> list[list[_IndexedDocument]]:
    chunks: list[list[_IndexedDocument]] = []
    current: list[_IndexedDocument] = []
    current_bytes = 0
    for document in documents:
        # Measure serialized NDJSON, not source JSON, because action lines count toward limits.
        document_bytes = len(_bulk_body(index_name, [document]))
        if current and current_bytes + document_bytes > max_bytes:
            chunks.append(current)
            current = []
            current_bytes = 0
        current.append(document)
        current_bytes += document_bytes
    if current:
        chunks.append(current)
    return chunks


def _bulk_body(index_name: str, documents: list[_IndexedDocument]) -> bytes:
    lines: list[str] = []
    for item in documents:
        lines.append(
            json.dumps(
                {"index": {"_index": index_name, "_id": item.document_id}},
                separators=(",", ":"),
            )
        )
        lines.append(json.dumps(item.document, separators=(",", ":"), sort_keys=True))
    return ("\n".join(lines) + "\n").encode()


def _validated_bulk_items(
    status: int,
    response: dict[str, Any],
    expected_count: int,
) -> list[dict[str, Any]]:
    if status < 200 or status >= 300:
        raise IndexingError(
            BULK_REQUEST_FAILED,
            http_status=status,
            backend_error_type=_response_error_type(response),
        )
    items = list(response.get("items", []))
    if len(items) != expected_count:
        raise IndexingError(BULK_COUNT_MISMATCH)
    return items


def _response_error_type(response: dict[str, Any]) -> str | None:
    error = response.get("error")
    if not isinstance(error, dict):
        return None
    return _safe_backend_error_type(error.get("type"))


def _safe_backend_error_type(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    normalized = value.strip().lower()
    if not normalized:
        return None
    # Unknown backend values may contain sensitive content; collapse them to a fixed category.
    return normalized if normalized in _ALLOWED_BACKEND_ERROR_TYPES else "other"


def _json_body(payload: bytes) -> dict[str, Any]:
    """Parse a response body; a non-JSON body (e.g. a plain-text 429) becomes {}.

    The caller decides from the HTTP status, so a throttled request is reported as 429
    instead of failing as an unexpected JSON decode error.
    """
    if not payload:
        return {}
    try:
        parsed = json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _canonicalize_path(path: str) -> str:
    """Percent-encode a request path's query string into SigV4 canonical form.

    botocore's ``SigV4Auth`` signs the URL's query string verbatim, while the service
    side re-encodes it per the SigV4 canonicalization rules (RFC 3986: everything
    outside unreserved characters becomes percent-encoded, so ``*`` -> ``%2A``). A raw
    query value such as ``fields=*`` therefore produces a signature the backend
    rejects. Encoding the query string before signing makes the signed bytes and the
    wire bytes identical, so both sides canonicalize to the same string.
    """
    raw_path, separator, query = path.partition("?")
    if not separator:
        return path
    encoded_pairs = []
    for pair in query.split("&"):
        key, key_separator, value = pair.partition("=")
        encoded_key = quote(unquote(key), safe="-_.~")
        if key_separator:
            encoded_pairs.append(f"{encoded_key}={quote(unquote(value), safe='-_.~')}")
        else:
            encoded_pairs.append(encoded_key)
    return f"{raw_path}?{'&'.join(encoded_pairs)}"


class SignedOpenSearchTransport:
    """Small SigV4 HTTP transport using botocore included in the Lambda runtime."""

    def __init__(self, *, endpoint: str, region: str, service: str) -> None:
        normalized_endpoint = endpoint.strip().rstrip("/")
        if normalized_endpoint.startswith("https://"):
            self.endpoint = normalized_endpoint
        elif "://" in normalized_endpoint:
            raise ValueError(INVALID_ENDPOINT)
        else:
            self.endpoint = f"https://{normalized_endpoint}"
        self.region = region
        self.service = service

    def request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, Any]]:
        from botocore.auth import SigV4Auth  # type: ignore[import-not-found]
        from botocore.awsrequest import AWSRequest  # type: ignore[import-not-found]
        from botocore.session import Session  # type: ignore[import-not-found]

        url = f"{self.endpoint}{_canonicalize_path(path)}"
        # SigV4 requires the digest of the exact bytes sent on the wire.
        headers = {
            "Content-Type": "application/x-ndjson" if path == "/_bulk" else "application/json",
            "x-amz-content-sha256": hashlib.sha256(body or b"").hexdigest(),
        }
        credentials = Session().get_credentials()
        if credentials is None:
            raise RuntimeError(CREDENTIALS_UNAVAILABLE)
        request = AWSRequest(method=method, url=url, data=body, headers=headers)
        SigV4Auth(credentials.get_frozen_credentials(), self.service, self.region).add_auth(request)
        prepared = request.prepare()
        http_request = urllib.request.Request(  # noqa: S310
            url,
            data=body,
            headers=dict(prepared.headers.items()),
            method=method,
        )
        try:
            with urllib.request.urlopen(http_request, timeout=30) as response:  # noqa: S310
                return response.status, _json_body(response.read())
        except urllib.error.HTTPError as error:
            return error.code, _json_body(error.read())
