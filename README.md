# Manifest MedEx Data Quality Platform

A private, serverless AWS ingestion platform for parsing, indexing, and tracking HL7 v2 messages and CCDA documents.

| Section | Description |
| --- | --- |
| [Overview](#overview) | Purpose, scope, and current limitations |
| [Architecture](#architecture) | Format-specific ingestion paths and durable destinations |
| [Description](#description) | Technology, repository structure, parsing, and security |
| [Deployment](#deployment) | Prerequisites, configuration, validation, synthesis, and deployment |
| [Usage](#usage) | Input conventions, outputs, and post-deployment checks |
| [Development tools](#development-tools) | HL7 dictionary generation and query-parity validation |
| [Operations and troubleshooting](#operations-and-troubleshooting) | Retries, alarms, costs, and common failures |
| [Data and security rules](#data-and-security-rules) | Requirements for clinical and identifying data |
| [Support](#support) | How to report issues safely |
| [License](#license) | Current licensing status |
| [Disclaimers](#disclaimers) | Evaluation and production-use caveats |

# Overview

Manifest MedEx Data Quality Platform is an AWS CDK application that creates separate HL7 v2 and CCDA ingestion lanes plus an authenticated, same-origin clinical-message explorer. New objects in a private, versioned Amazon S3 raw-data bucket are routed through Amazon EventBridge and format-specific Amazon SQS queues to two Amazon ECS on AWS Fargate ingestion services, one per format. Each service's workers parse their input, writes deterministic JSON to parsed S3, indexes a query-oriented projection in Amazon OpenSearch Serverless, and upserts document-location metadata through the Amazon Aurora PostgreSQL Data API. An optional, internal Prism-compatible intake API accepts the same JSON senders post to Prism today and feeds it into the same pipeline. An isolated explorer Lambda serves Cognito-authorized metadata and bounded body reads to a React frontend hosted in private S3 behind CloudFront Origin Access Control.

The design keeps the raw object as the complete source of truth while exposing a deliberately bounded search projection for supplied dashboard requirements. It emphasizes private networking, encryption, least-privilege access, deterministic retries, retained storage, and diagnostics that do not reveal clinical content or identifiers.

This repository is an implementation prototype. It does not establish HL7 profile conformance, CCDA template conformance, customer-data parity, production capacity, or regulatory compliance. Validate those concerns independently before handling production or regulated data.

# Architecture

![Architecture Diagram](doc/arch_diagram.png)

# Description

## Technology stack

| Category | Technology | Purpose |
| --- | --- | --- |
| Infrastructure | [AWS CDK v2](https://docs.aws.amazon.com/cdk/v2/guide/home.html), Python | Defines and synthesizes the complete platform |
| Object storage | [Amazon S3](https://aws.amazon.com/s3/) | Versioned raw, parsed, error, and access-log storage |
| Routing | [Amazon EventBridge](https://aws.amazon.com/eventbridge/) | Routes new objects by format prefix |
| Buffering | [Amazon SQS](https://aws.amazon.com/sqs/) | Isolated processing queues and dead-letter queues |
| Ingestion compute | [Amazon ECS on AWS Fargate](https://aws.amazon.com/fargate/) | ARM64 queue workers for HL7 and CCDA, scaled on queue backlog |
| Message intake (optional) | FastAPI on Uvicorn, Application Load Balancer (internal), ECS on Fargate, AWS Secrets Manager | Prism-compatible HTTPS intake API with per-sender API keys |
| Compute | [AWS Lambda](https://aws.amazon.com/lambda/) | Python 3.14 ARM64 explorer API, reports, and reingestion |
| Image build | [AWS CodeBuild](https://aws.amazon.com/codebuild/), Amazon ECR | Builds the worker image during `deploy.sh`; no local Docker needed |
| Web and API | React, Vite, TypeScript, CloudFront, HTTP API | Same-origin clinical-message explorer and API proxy |
| Identity | Amazon Cognito | Hosted UI Authorization Code with PKCE and JWT route authorization |
| Search | [Amazon OpenSearch Serverless](https://aws.amazon.com/opensearch-service/features/serverless/) | Query-oriented HL7 and CCDA indexes |
| Metadata | [Amazon Aurora PostgreSQL](https://aws.amazon.com/rds/aurora/) 16.8 | Document-location metadata through the Data API |
| Security | AWS KMS, IAM, VPC endpoints | Encryption, least privilege, and private service access |
| Monitoring | Amazon CloudWatch, Container Insights | Encrypted logs, queue-age, DLQ, worker-capacity, and Aurora-capacity alarms |
| Parsing | `hl7==0.4.5`, `defusedxml==0.7.1` | Lenient HL7 parsing and hardened XML parsing |
| Development | `uv`, Ruff, mypy, pytest, cdk-nag | Reproducible dependencies and automated validation |

Runtime dependencies are hash-pinned in `lambda-requirements.txt`. CDK dependencies and development tools are exactly pinned in `pyproject.toml` and `uv.lock`.

## Project structure

```text
.
├── app.py                         # CDK application entry point and cdk-nag registration
├── cdk.json                       # Default CDK context
├── lambda-requirements.txt        # Hash-pinned Lambda dependencies
├── Makefile                       # Installation, validation, and HL7 tool targets
├── pyproject.toml                 # Project, test, lint, and type-check configuration
├── src/
│   ├── config.py                  # Validated deployment context and safety constraints
│   ├── stack.py                   # AWS infrastructure and Lambda asset bundling
│   ├── parser.py                  # HL7 splitting, parsing, identity, and ROOT projection
│   ├── ccda_parser.py             # Secure CCDA parsing and CD projection
│   ├── customer_field_catalog.py  # Customer-backed HL7 names and CCDA section aliases
│   ├── document_handler.py        # Shared S3, parse, search, and metadata workflow
│   ├── hl7_handler.py             # HL7 batch handler (run by the ECS worker)
│   ├── ccda_handler.py            # CCDA batch handler (run by the ECS worker)
│   ├── explorer_handler.py        # Authenticated list, detail, and bounded body API
│   ├── search_store.py            # OpenSearch mappings, bulk writes, and SigV4 transport
│   └── metadata_store.py          # Aurora schema, indexes, and Data API upserts
├── worker/
│   ├── worker.py                  # SQS polling supervisor with graceful SIGTERM shutdown
│   ├── Dockerfile                 # ARM64 worker image (built by CodeBuild)
│   └── requirements.txt           # Exact image-only dependencies (boto3; FastAPI and Uvicorn for intake)
├── intake/
│   └── server.py                  # Optional Prism-compatible intake API (FastAPI app: auth, validation, S3 writes)
├── infra/worker-image-build.yaml  # ECR repository + CodeBuild project, deployed by deploy.sh
├── web/                           # React/Vite/TypeScript authenticated explorer
│   ├── src/                       # OIDC, API client, query, and UI source
│   ├── public/config.json         # Non-secret local runtime-config placeholder
│   ├── package.json               # Exact frontend dependency pins
│   └── package-lock.json          # Reproducible npm dependency graph
├── tests/                         # Unit, integration-style, CDK, and cdk-nag tests
└── tools/
    ├── generate_hl7_dictionary.py # Development-only HL7 v2.6 label generator
    ├── probe_hl7_versions.py      # Cross-version datatype comparison
    └── validate_against_customer_queries.py
                                      # Delivered query-path parity check
```

The Lambda artifact and the worker image contain the runtime `src` modules and exact runtime dependencies; the worker image also contains `intake/`, which the optional intake service runs. Tests, tools, caches, all of `web/`, `src/stack.py`, and `src/config.py` are excluded from both local and Docker fallback bundles.

## HL7 v2 processing

The HL7 parser supports:

- UTF-8 files with CR, LF, or CRLF segment separators.
- Optional MLLP framing.
- Multiple concatenated messages split at `MSH` segments.
- Delimiters declared dynamically in `MSH`.
- Standard safe escape decoding.
- Message-type metadata extraction, including ADT, MDM, ORU, RDE, and VXU.
- Unknown and locally defined segments.
- Whole-object provenance checksums and deterministic per-message content IDs.
- HL7 timestamp normalization; timestamps without offsets are interpreted as UTC.
- A 512 MiB raw-object limit (`hl7_max_object_mb`). Files over 8 MiB are streamed and processed 500 messages at a time, so memory does not grow with the file (a 126 MB, 8,000-message batch peaks at ~170 MB) and batches never need to be split by hand.

The indexed `ROOT` projection is driven by the committed customer field catalog. It contains 621 unambiguous, standards-backed HL7 v2.6 fields across 30 segment families whose exact output labels occur in the August 24 Kibana export. Composite datatype and subcomponent names are projected recursively, and repetitions remain arrays. Elasticsearch metadata, Prism enrichment keys, derived `_text`/`_resolution`/`_string` fields, and numeric nodes beyond valid segment ranges are intentionally excluded. `segmentCounts` still records every observed segment type; locally defined segments remain counted but are not fabricated into the customer projection.

Parser output identifies the implementation as version `1.1.0`. HL7 document IDs are `SHA-256(bucket + key + SHA-256(normalized message))`; exact duplicate messages under one S3 key collapse to the first occurrence and retain its `messageOrdinal`. S3 version IDs and ETags remain provenance metadata but do not affect HL7 identity.

## CCDA processing

CCDA XML is parsed with `defusedxml`. The parser rejects DTDs, entities, external references, excessive markup, unsafe nesting depth, malformed XML, and roots other than `ClinicalDocument`.

The indexed `CD` projection covers structured fields used by supplied dashboard queries for patient role, custodian, medications, immunizations, problems, procedures, results, vital signs, and social history. Seven canonical sections are resolved by their standard LOINC codes. Other structured sections can be resolved by title or code display name through 108 normalized concepts representing all 116 exact section aliases observed in the August 24 Kibana export. Recognized sections generically project supported `substanceAdministration`, `organizer`, `act`, `observation`, and `procedure` entries. Narrative section bodies remain excluded from `CD`; only chief complaint and reason for visit are copied to top-level fields (see below).

A file may also contain **several concatenated CCDA documents** (each with or without its own `<?xml?>` declaration). The XML parser itself splits them, so text inside comments or CDATA cannot cause a false split. Each document is parsed with the same protections and stored as its own document with a `documentOrdinal`; its ID uses the document's own content, so exact duplicates in one file collapse. Concatenated files must be UTF-8. Single-document files are unchanged.

CCDA parser output identifies the implementation as version `1.1.0`. CCDA document IDs are `SHA-256(bucket + key + SHA-256(exact raw XML bytes))` (for a document within a multi-document file, the SHA-256 of that document's XML). Identical XML bytes under one S3 key resolve to the same logical document across source versions; byte-level formatting changes create a new ID. S3 version IDs and ETags remain provenance metadata but do not affect CCDA identity.

## Prism top-level fields

Besides `ROOT` (HL7) and `CD` (CCDA), documents carry the top-level fields of the customer's Prism indexes (August 24 Kibana export), with the same names and types. The index mappings declare them; an index created by an earlier version gets the missing ones added on the first write after upgrading (fields it already has keep their type).

| Field | HL7 | CCDA |
| --- | --- | --- |
| `patientId`, `patientIdAa` | PID-3 first repetition (CX.1, CX.4.1) | `recordTarget/patientRole/id` (`@extension`; `@assigningAuthorityName`, else `@root`) |
| `sourceMessageId` | MSH-10 | `ClinicalDocument/id` (`@extension`, else `@root`) |
| `sendingApplication` | MSH-3.1 | envelope only |
| `messageEventType` | MSH-9 as `ADT_A08` | envelope only |
| `messageTime`, `clinicalTime` | MSH-7 | `effectiveTime` |
| `sha256` | SHA-256 of the normalized message | SHA-256 of the document XML |
| `createdTime`, `updatedTime` | ingestion time of this write | same |
| `messageReceivedDate` | envelope, else ingestion time | same |
| `patientFullId` | `patientId^patientIdAa` | same |
| `sourceMessageType` | `HL7V2` | `CCDA` |
| `messageStatus` | `PROCESSED` | same |
| `author`, `authorOther` | — | first CDA author, and the rest: name, identifiers, code, address, phones, device, organization, and time, in Prism's `x` / `xOther {count, entry}` shape |
| `chiefComplaint`, `reasonForVisit` | — | narrative text of section 10154-3 / 29299-5 (46239-0 fills both), or a section titled so; whitespace collapsed, first 2,000 characters |
| `patientMpiId`, `patientMpiId_old`, `sourceFacility`, `messageProcessedLevel`, `resultType`, `sourceLastUpdatedTime`, `timeZoneId` | envelope only | envelope only |

For messages received through the intake API, envelope values replace the values read from the message. Prism-internal fields are not produced: `*Keys` (allergy, condition, medication, and so on), `documentKey`, `messageKey`, `messagePatientKey`, `visitKey`, `carePlanKey`, `objectKey`, `objectKeyRaw`, `entityType`, `messageIteration`, `createdBy`, `updatedBy`, and `prism.*`. They reference records and processing inside Prism.

## Metadata contract

Aurora stores document identity, source format, normalized document time, ingestion time, and durable S3 locations:

```sql
CREATE TABLE IF NOT EXISTS document_metadata (
    document_id        TEXT PRIMARY KEY,
    source_format      TEXT NOT NULL
                       CHECK (source_format IN ('hl7-v2', 'ccda')),
    document_time      TIMESTAMPTZ,
    ingested_time      TIMESTAMPTZ NOT NULL,
    raw_s3_uri         TEXT NOT NULL,
    raw_version_id     TEXT,
    parsed_s3_uri      TEXT NOT NULL,
    parsed_version_id  TEXT
);
```

`document_time` comes from HL7 MSH-7 or CCDA `effectiveTime`; `ingested_time` comes from the S3 EventBridge event. Stored locations are `s3://bucket/key` references rather than expiring presigned URLs.

Newest-first explorer reads use keyset pagination over `(ingested_time, document_id)` with no `OFFSET`. Each list request also runs an exact `COUNT(*)` over the active ingestion-time/source-format filters so the UI can display the total result count and total pages. Exact counts can add latency on very large ranges even with the indexes below. `_ensure_schema()` creates these idempotent indexes for a new or empty table:

```sql
CREATE INDEX IF NOT EXISTS document_metadata_ingested_document_idx
ON document_metadata (ingested_time DESC, document_id DESC);

CREATE INDEX IF NOT EXISTS document_metadata_format_ingested_document_idx
ON document_metadata (source_format, ingested_time DESC, document_id DESC);
```

For an existing production table, normal `CREATE INDEX` can block writes. Run the equivalent `CREATE INDEX CONCURRENTLY IF NOT EXISTS` statements as a separately reviewed, one-off maintenance operation instead. `CONCURRENTLY` is intentionally absent from schema initialization (run by the ingestion workers) because PostgreSQL does not permit it inside the Data API's implicit transaction.

## Infrastructure and security

The stack creates:

- One rotating customer-managed KMS key.
- Private, versioned raw, parsed, and error S3 buckets with KMS encryption and retained deletion policies.
- A private, versioned frontend S3 bucket served only through CloudFront Origin Access Control.
- A separate access-log bucket.
- Separate KMS-encrypted HL7 and CCDA queues, each with a 14-day DLQ and a maximum receive count of five.
- One ECS cluster with Container Insights and two Fargate ARM64 ingestion services in isolated subnets, with no public IP, KMS-encrypted 30-day logs, and deployment circuit-breaker rollback. See [Ingestion workers](#ingestion-workers).
- One Python 3.14 ARM64 explorer Lambda in isolated subnets with read-only object access, Data API `ExecuteStatement`, and 4 MiB response caps.
- Cognito Hosted UI, one public PKCE app client, and a Cognito-authorized HTTP API with no default stage.
- One CloudFront distribution using private S3 OAC for static assets and an uncached `/api/*` behavior for HTTP API.
- An isolated, no-NAT VPC with rejected-traffic flow logs.
- S3 and DynamoDB gateway endpoints plus private OpenSearch Serverless, RDS Data API, Lambda, SQS, ECR (API and Docker), and CloudWatch Logs interface endpoints (and Secrets Manager when the intake API is enabled).
- Optional (`enable_intake`): an internal HTTPS Application Load Balancer, a Fargate intake service, a Secrets Manager API key, and a private request-archive bucket. See [Optional message intake API](#optional-message-intake-api).
- One private Aurora PostgreSQL 16.8 Serverless v2 writer with 2–16 ACU (configurable), 35-day backups, deletion protection, Data API, IAM database authentication, KMS encryption, and retained storage.
- One private OpenSearch Serverless `SEARCH` collection with `hl7-messages-v1` and `ccda-documents-v1`.
- Queue-age, dead-letter-queue, and worker-at-maximum-tasks alarms for both formats, plus an Aurora capacity alarm.

There is no public Aurora instance, RDS Proxy, reader instance, NAT gateway, direct PostgreSQL connection, or port 5432 ingress rule.

Every environment uses Aurora deletion protection and 35-day Aurora backups. Production also enables stack termination protection and OpenSearch standby replicas. Stored data and the OpenSearch collection remain retained when the stack is deleted; plan an explicitly approved retention or disposal process. Because deletion protection is on everywhere, tearing down even a dev stack requires first turning it off on the Aurora cluster (`aws rds modify-db-cluster --db-cluster-identifier <id> --no-deletion-protection --apply-immediately`), which is a deliberate, reviewed step.

**OpenSearch standby replicas.** `prod` creates the collection with standby replicas enabled (a second copy in another Availability Zone, roughly double the OCU floor); every other environment creates it without them. This is fixed when the collection is created: OpenSearch Serverless does not support changing it on an existing collection, so switching later means creating a new collection and reindexing. Decide before the first production deploy.

**OpenSearch capacity limits.** OpenSearch Serverless scales OCUs automatically up to the account's maximum indexing and search capacity setting. Under a heavy ingestion backlog that cap, not the worker count, can become the throughput limit. Check it with `aws opensearchserverless get-account-settings` and raise it in the OpenSearch Serverless console (**Capacity limits**) if needed; see [Managing capacity limits](https://docs.aws.amazon.com/opensearch-service/latest/developerguide/serverless-scaling.html).

## Ingestion workers

Each format has its own ECS service. A task runs a small supervisor (`worker/worker.py`) that starts `workers` processes; each long-polls its queue (20 s), hands the received messages to the existing format handler in the same `{"Records": [...]}` shape SQS gives Lambda, and deletes only the messages the handler reports as processed. A message the handler reports as failed (for example OpenSearch throttling with HTTP 429) is released back to the queue early with a backoff of 10 s, 20 s, 40 s, 80 s, then 2 minutes, and moves to the DLQ after five receives (about 2.5 minutes of retries). The queue's 5-minute visibility timeout is only the safety net for a worker that dies without reporting (out of memory, killed task, hang): its messages reappear after 5 minutes.

| Setting | HL7 | CCDA | Why |
| --- | --- | --- | --- |
| Task size | 1 vCPU / 2 GB | 1 vCPU / 8 GB | Measured: HL7 ~420 MB per task; CCDA ~10× the file size to parse and ~16× inside a worker (100 MB → ~1.6 GB). Four ~100 MB CCDAs at once (~6.5 GB) fit 8 GB |
| Largest file | 512 MiB (streamed in 500-message chunks) | 110 MiB | Per-lane `*_max_object_mb`; MX sends 20-30 MB CCDAs routinely and up to ~100 MB longitudinal CCDAs |
| Worker processes per task | 8 | 4 | HL7 is I/O-bound; CCDA parsing is CPU-bound at 4 |
| Messages per receive | 10 | 1 | CCDA documents are large; one at a time bounds memory |
| Tasks (min / max) | 2 / 20 | 2 / 20 | Minimum: two tasks across AZs for availability (4 during work hours). Maximum: 20 for safety headroom; load-tested to 15 (HL7) and 10 (CCDA) |
| Backlog target per task | 1,000 | 50 | Roughly 1–2 minutes of work per task at measured throughput |

All values are production defaults in every environment and can be overridden in `config.yaml` (`hl7_*`, `ccda_*`).

**Scaling.** Each worker service has two target-tracking scaling policies. ECS scales out when any of them asks for more tasks, and scales in only when all of them agree.
1. **Backlog per task** (target tracking): *visible messages ÷ running tasks* (SQS `ApproximateNumberOfMessagesVisible` ÷ Container Insights `RunningTaskCount`, combined with metric math) is kept near `backlog_target`: 1,000 for HL7 (~50 s of work per task) and 50 for CCDA (~2 minutes for 20–30 MB documents). This follows AWS's guidance to scale queue consumers on backlog per task rather than raw queue depth, with the target set to acceptable latency ÷ per-task processing time.
2. **CPU** (target tracking): average task CPU near `cpu_target` (70%). It catches load the message count misses, such as a few very large documents, and stops scale-in while tasks are still busy.
No step policy is used: target tracking scales out after three 1-minute datapoints (measured ~5 minutes from a burst to the maximum), and the work-hours minimum covers the daytime peak. A 1-datapoint step policy was tried and removed; it saved little and duplicated the backlog signal.

Scale-out cooldowns are 60 s; target-tracking scale-in waits 300 s. The service template has no desired count, so a deploy never resets a scaled-out service. **Work hours:** on weekdays 08:00–17:00 in `work_hours_timezone` (default America/Los_Angeles), both worker services, and the intake service when enabled, keep at least `work_hours_min_tasks` (default 4) running, so the daytime peak never waits for scale-out; outside those hours the minimum is 2. Set `work_hours_min_tasks: 0` to turn this off. A `WorkerAtMaxTasks` alarm fires when a service has been at its maximum for 15 minutes; raise `*_max_tasks` if that happens regularly, after checking Aurora and OpenSearch headroom. The `QueueAgeAlarm` fires when messages have waited more than 5 minutes for 5 minutes.

**Long files.** One queue message is one source file, so a large multi-message HL7 file can take longer than the 5-minute visibility timeout. While a batch is processing, a heartbeat renews its visibility every 100 seconds (three times per timeout), so SQS never hands the same file to a second worker partway through. The heartbeat stops after 15 minutes, so a stuck worker cannot hold a batch longer than that. Logs show `visibility_extended`. Parsed documents are written 8 at a time and Aurora rows in batches of 500, so a file with thousands of messages finishes in minutes. Large HL7 batches are streamed twice: the first pass computes the file checksum and validates encoding and every MSH header before anything is written; the second processes 500 messages at a time. Each chunk is written to parsed S3, then Aurora, then the search index. A file that fails partway has its earlier chunks fully stored, and the retry completes the rest with the same document IDs. Size limits: HL7 512 MiB, CCDA 110 MiB.

**Graceful shutdown.** On scale-in or deployment, ECS sends SIGTERM. Every worker stops polling, finishes the batch it holds, deletes what succeeded, and exits. The container stop timeout is 120 seconds (the Fargate maximum); a batch still running after that is killed and its messages are retried after the 5-minute visibility timeout, so nothing is lost.

**Image.** `deploy.sh` deploys a small companion stack (`<stack>-worker-build`: a private ECR repository and an ARM64 CodeBuild project), uploads the worker source, builds the image in CodeBuild, and pins the ECS task definitions to the image digest. The image tag is a hash of the source, so an unchanged worker is not rebuilt. Plain `cdk deploy` without a digest produces a placeholder image that cannot start; use `deploy.sh`.

## Optional message intake API

For senders that post Prism's Clinical Message Intake JSON, an optional intake service (`enable_intake`, off by default) runs behind an **internal** HTTPS load balancer. It validates the request, writes the decoded message to `incoming/...` (so the normal pipeline picks it up) and the envelope to an encrypted sidecar under `envelopes/...`. It archives the exact request in a private bucket with time-limited retention. The worker merges the envelope into every document as top-level fields, named like Prism's index: `patientId`, `patientIdAa`, `patientMpiId`, `patientMpiId_old`, `sourceFacility`, `sourceFacilityId` (overrides MSH-4), `messageEventType`, `resultType`, `sendingApplication`, `receivingApplication`, `sourceMessageId`, `messageDate`, `sourceLastUpdatedTime`, `timeZoneId`, `clinicalMessageType`, `messageProcessedLevel`, `messageReceivedDate`, `otherAttributes` and `contentOtherAttributes` (free-form attributes are dropped if they exceed 200 values or 5 levels). Messages received through the API are identified by their stable key, so a re-sent message replaces the earlier document. One content entry is ingested: the `PROCESSED` entry when the request has one, otherwise the `RAW` entry. Either goes through the same pipeline, and the indexed `messageProcessedLevel` shows which one was used (`PROCESSED` or `RAW`); the other entry stays only in the request archive. Each configured sender (`intake_sender_ids`, up to five) has its own API key, and every message records which sender delivered it. Setup, authentication (API keys per the customer's request; mutual TLS recommended), and verification are in DEPLOYMENT.md.

## Aurora capacity

Aurora Serverless v2 runs between `aurora_min_acu` (default 2) and `aurora_max_acu` (default 16). The minimum keeps the writer warm, so ingestion never waits for a scale-up from idle. The maximum is a cost and safety ceiling, not a target: you pay only for the ACUs actually used. Sizing guidance:

1. Start at 16 ACU.
2. Load-test with production-like volume, including a backlog drain, and watch `ServerlessDatabaseCapacity` and `ACUUtilization`.
3. Review after one to three months of real traffic.
4. Set the maximum to about twice the observed peak.

The `MetadataClusterCapacityAlarm` fires when capacity stays above 80% of the maximum for 15 minutes. That is the signal to raise `aurora_max_acu` (an in-place change with no downtime) or reduce worker concurrency.

## Authenticated message explorer

The stack also provides a same-origin, authenticated browser explorer:

```text
CloudFront
├── default behavior → private frontend S3 bucket through Origin Access Control
└── /api/*           → HTTP API api stage → explorer Lambda in isolated subnets
                                             ├── RDS Data API endpoint
                                             └── S3 gateway endpoint
```

The React/Vite/TypeScript source is under `web/`. Dependencies use exact versions in `package.json` and a committed npm lockfile. CDK deploys `web/dist` to a private S3 bucket and writes a non-secret runtime `config.json`. CloudFront disables API caching, forwards the bearer token and query values while replacing the origin `Host`, and applies HSTS, `nosniff`, and frame-deny headers. CloudFront request logging and API stage access logging are intentionally disabled because the required routes contain document IDs; the body-read Lambda emits the narrower audit event described below.

Cognito Hosted UI authentication is mandatory. Self-signup is disabled, the password minimum is 14 characters with complexity requirements, software TOTP MFA is available, and the public app client uses Authorization Code with PKCE. Every route uses the same Cognito JWT authorizer; there is no unauthenticated demo route or API default stage. The frontend keeps tokens in memory and stores only transient OIDC state and the PKCE verifier in tab-scoped `sessionStorage` so the Hosted UI redirect can complete.

The API contract is:

- `GET /api/messages?from&to&source_format&limit&cursor` — newest-first metadata with exact `totalCount`; `from` is an inclusive `ingested_time` lower bound and `to` is an exclusive `ingested_time` upper bound, matching Entity Explorer's `createdTime >=` / `<` range behavior; default 50, maximum 200, opaque forward cursor. The UI derives result ranges and total pages from the exact count and exposes numbered controls for sequentially discovered keyset pages without using `OFFSET`.
- `GET /api/messages/{documentId}` — one metadata record and its durable storage references.
- `POST /api/messages/{documentId}/body` with `{ "variant": "raw" | "parsed" }` — direct content with the appropriate text, XML, or JSON content type. Responses carry `x-body-total-bytes` and `x-body-truncated`; a raw body over 4 MiB returns its first 4 MiB with `x-body-truncated: true`, and a parsed body over 4 MiB returns 413.
- `POST /api/messages/{documentId}/download-url` with `{ "variant": "raw" | "parsed" }` — a 60-second presigned S3 URL for the full stored version, returned as `{ "url", "filename", "expiresInSeconds" }`.
- `POST /api/query` with `{ "sql": "..." }` — execute one unrestricted SQL statement and return generic columns, rows, and the affected-record count. SQL text is limited to 100,000 characters and the serialized result to 4 MiB.

The UI provides Messages and SQL query views. SQL queries can be named, saved, loaded, and deleted using browser `localStorage`; they are not synchronized between browsers or users. A visible loading spinner is shown while SQL executes. SQL result rows containing a valid `document_id`, `documentId`, or `_id` open the same authenticated detail pane and audited Raw/Parsed body endpoints as the Messages view.

Body content shown in the viewer is fetched server-side from the exact stored S3 version. Synchronous bodies are capped at 4 MiB and read through a bounded stream to remain below Lambda/API response limits. A larger raw body is shown as a truncated preview with a **Download full file** button; a larger parsed body shows only the button. A successful body read writes a structured audit event containing the authenticated JWT `sub`, document ID, variant, whether it was truncated, and timestamp, but never the body, clinical fields, S3 key, SQL, or raw backend response.

Full-file downloads use a presigned S3 GET minted by the explorer Lambda after JWT authentication. The URL is signed with SigV4 for the bucket, key, and exact version from the metadata row (never caller input), forces `Content-Disposition: attachment`, and expires 60 seconds after issue. The expiry applies to starting the request, so a transfer that started in time completes. The browser follows the URL through a hidden link rather than rendering the file, so the raw and parsed buckets need no CORS rule. Each issued URL writes a `message_body_download_url_issued` audit event with the caller `sub`, document ID, variant, expiry, and timestamp; the URL itself is never logged. A presigned URL is a bearer credential until it expires: anyone holding it within the 60 seconds can download that one object without signing in, and S3 access logs attribute the read to the explorer role rather than the user. Successful SQL execution emits the caller `sub`, timestamp, row count, and affected-record count without logging the SQL text or returned values.

This prototype provides authentication but not row-, facility-, or tenant-level authorization: every authenticated user in the pool can read every metadata row and body. The SQL console is deliberately unrestricted and uses the generated Aurora administrative credential, so any authenticated user can execute modifying or destructive SQL against the database, including changing or dropping metadata objects. IAM grants only `rds-data:ExecuteStatement`, but that action does not make SQL read-only. Before production, federate the user pool to the customer identity provider through approved SAML or OIDC configuration, add an authorization policy/data model, and replace the administrative credential with a database role whose grants match the intended console permissions.

## Parsed-zone reingestion

The SQL tab can restore historical documents from the durable parsed S3 zone into the OpenSearch hot window without reparsing raw input. The parsed JSON is indexed as stored, with one exception agreed with the customer: `ingestTime` is set to the reingestion time so restored documents appear as new arrivals in time-based views, and the original arrival time is retained as `originalIngestTime`. That field is declared in both index mappings: the reindexer role holds `aoss:WriteDocument` but not `aoss:UpdateIndex`, so any field it wrote that the mapping did not already declare would trigger a dynamic mapping update and be rejected with 403. A test asserts every field the reindexer adds is declared. The stored `documentId` is used as the OpenSearch `_id`, and the S3 parsed object is never modified. Parser-version routing or upgrades are deliberately deferred; a document produced by an older parser is restored unchanged and counted as stale.

A reingestion can select documents in two ways:

- Check rows from the current SQL result and choose **Reingest selected**. At most 10,000 explicit document IDs are accepted.
- Choose **Reingest all results**. The backend previews an exact distinct-document count, shows a confirmation, and reruns the selection asynchronously. SQL selections are capped at 100,000 documents.

A reingestion SQL statement must be a single SELECT-only statement, contain a `document_id` projection, and contain no comments, additional statements, DML, DDL, `COPY`, procedure calls, or row locks. One trailing semicolon is accepted and removed only for safe derived-table execution; the submitted text remains verbatim in the authenticated job record. This guard is intentionally separate from the general `/query` endpoint, which remains unrestricted. The planner joins the selection to the validated `document_metadata` table and pages by `document_id > :cursor` with no `OFFSET` added by the planner.

The API creates a job in the KMS-encrypted reingestion DynamoDB table and asynchronously invokes a dedicated planner Lambda. The planner runs in isolated subnets, resolves `parsed_s3_uri` and `source_format` through the private RDS Data API endpoint, and sends bounded batches of ten to the KMS-encrypted reindex SQS queue. A small delay between batches limits queue fan-out. The queue has its own DLQ, age alarm, and DLQ-content alarm.

The DB-free reindexer Lambda runs in isolated subnets with reserved concurrency 5 and SQS partial-batch failure reporting. It reads only the parsed bucket, validates the stored JSON identity/format, and calls the existing deterministic `index_documents` path. It does not import either parser or forward data to ingestion queues. Current parser versions are injected into its environment at synth time only to classify stale stored parses.

Jobs expose these atomic counters:

- `enqueued`: accepted SQS messages.
- `reindexed`: parsed documents restored successfully.
- `reindexedStaleParser`: successful restores whose stored `parserVersion` differs from the current format parser; this is a subset of `reindexed`.
- `missingParsed`: metadata referenced a parsed object that no longer exists; skipped without a DLQ failure.
- `failed`: records that reached the terminal retry attempt.

The SQL tab polls the jobs list and shows status, requester, expected count, all five counters, timestamps, and expandable SQL for SQL-mode jobs. Job creation logs only the caller, mode, count, SQL SHA-256, job ID, and timestamp. Message content, selected IDs, SQL results, and clinical values are never logged.

The reindex queue has at-least-once delivery semantics. Restoring a duplicate is safe because OpenSearch uses the deterministic `documentId`, but in the rare case of a true duplicate delivery the advisory counters can overcount and may mark a job complete before another queued record finishes. The 15-minute queue visibility timeout exceeds the 5-minute worker timeout, reducing normal redelivery; exact per-message completion would require a separate idempotency ledger and is deferred for this development workflow.

Authenticated routes are:

- `POST /api/reingest/preview`
- `POST|GET /api/reingest/jobs`
- `GET /api/reingest/jobs/{jobId}`

## Reports

The authenticated **Reports** tab reproduces the fixed-definition Prism workflow without adding a scheduler or query builder. A report fixes its ordered sections and count-query rows; a run selects only the report, an inclusive `from`, an exclusive `to`, and 1–200 facilities returned by `/facilities`.

### Row-granular definition storage

Definitions are stored in one KMS-encrypted DynamoDB table using meaningful composite keys:

```text
PK = REPORT#<report-id>
SK = META
SK = SECTION#<storage-seq:03d>
SK = SECTION#<storage-seq:03d>#ROW#<storage-seq:03d>
```

Storage sequences use gaps (`010`, `020`, …) so rows and sections can be inserted between existing items without renumbering. The JSON `seq` remains a separate compatibility value, allowing the canonical `seed/p4p-prototype.json` import/export shape to round-trip unchanged. A full definition is assembled with one DynamoDB Query in SK order. Row updates and deletes condition on `updated_at`; stale editors receive HTTP 409.

Whole-definition import validates `schema/report_definition.schema.json`, writes a hidden `draft=true` META item, batch-writes sections/rows in groups of at most 25, and flips the draft visible only after every item succeeds. A failed import is never listed as a partial report. Export reassembles the clean interchange JSON. Every non-null row query is also validated independently and cannot contain `sourceFacilityId` or `messageTime` clauses.

### Definition and query example

A report definition fixes its sections, rows, target indexes, and OpenSearch query clauses. Users do not edit facility or date filters inside the definition; those filters are injected for each run.

```json
{
  "report_id": "example-adt-report",
  "name": "Example ADT Report",
  "description": "Counts selected A08 fields",
  "partition_field": "sourceFacilityId",
  "time_field": "messageTime",
  "sections": [
    {
      "seq": 10,
      "name": "ADT A08",
      "rows": [
        {
          "seq": 10,
          "label": "PID-3.1",
          "description": "A08 messages containing a patient identifier",
          "index": "hl7-messages-v1",
          "query": {
            "bool": {
              "filter": [
                {
                  "term": {
                    "ROOT.MSH.MSH_9_Message_Type.MSG_1": "ADT"
                  }
                },
                {
                  "term": {
                    "ROOT.MSH.MSH_9_Message_Type.MSG_2": "A08"
                  }
                },
                {
                  "exists": {
                    "field": "ROOT.PID.PID_3_Patient_Identifier_List.CX_1"
                  }
                }
              ]
            }
          }
        },
        {
          "seq": 20,
          "label": "PID-11",
          "description": "Placeholder until the customer supplies its Prism logic",
          "index": "hl7-messages-v1",
          "query": null
        }
      ]
    }
  ]
}
```

An implemented row stores only the query clause under `query`; it does not store `size`, `track_total_hits`, facility, or date constraints. A placeholder row uses `"query": null`: its label remains in the grid and CSV, its count cell is blank, and the runner does not send it to OpenSearch. A real query that executes and finds no documents produces `0`, which is distinct from a placeholder blank.

For a run scoped to facility `FACILITY-A` and August 2026, the runner turns the implemented row above into an effective request equivalent to:

```json
{
  "size": 0,
  "track_total_hits": true,
  "query": {
    "bool": {
      "filter": [
        {
          "term": {
            "ROOT.MSH.MSH_9_Message_Type.MSG_1": "ADT"
          }
        },
        {
          "term": {
            "ROOT.MSH.MSH_9_Message_Type.MSG_2": "A08"
          }
        },
        {
          "exists": {
            "field": "ROOT.PID.PID_3_Patient_Identifier_List.CX_1"
          }
        },
        {
          "term": {
            "sourceFacilityId": "FACILITY-A"
          }
        },
        {
          "range": {
            "messageTime": {
              "gte": "2026-08-01T00:00:00Z",
              "lt": "2026-09-01T00:00:00Z"
            }
          }
        }
      ]
    }
  }
}
```

The checked-in schema is `schema/report_definition.schema.json`. Larger working examples are available in `seed/p4p-prototype.json` and `seed/p4p-demo.json`.

Every application-level definition mutation writes its audit record in the same DynamoDB `TransactWriteItems` call as the row/section/META change. Row audit sort keys are `AUDIT#SECTION#<sseq>#ROW#<rseq>#<timestamp>` and include action, editor, timestamp, and the full prior item for updates/deletes. Import writes one `action=import` audit item with its source rather than one item per imported row. `GET /api/reports/{id}/history?limit=50` reads audit items newest-first. Audit items are ignored during definition assembly and cannot alter export JSON. Direct DynamoDB console or table API writes bypass this application-level audit; this limitation is accepted for the POC because the explorer API and seed/migration tool are the only supported writers.

### Spreadsheet editor and dry-run queries

The Reports grid renders sections side by side as Label/Count column pairs, with each section heading spanning its own pair. Counts come from the newest completed run and are summed across that run's selected facilities; cells remain blank before a run, placeholders show no query, and a real zero renders as `0`. Selecting a row opens an editor for label, description, index, and query JSON with optimistic Save/Delete actions. The report detail also offers **Edit full report JSON**, protected by the report META `updated_at` lock, and **Delete report**, which requires typing the exact report ID and permanently removes the definition while preserving a deletion audit under `AUDITLOG#deleted-reports`. **Test query** uses the same injection/count implementation as the async runner, with an optional facility selected from the directory and an optional paired date range. A zero result is called out as `0 matches — check field names`.

The API supports report import/export, gapped section/row insertion, conditional row update/delete, and `/query-test`; all routes use the same Cognito JWT authorizer.

### Runner and CSV compatibility contract

The dedicated 15-minute runner Lambda remains in isolated subnets. For each facility it injects a `sourceFacilityId` term and half-open `messageTime` range (`gte`/`lt`), uses `size: 0`, `track_total_hits: true`, and `_msearch` batches of at most 20 rows. Progress is persisted per facility. Any partition failure marks the run failed and uploads no partial ZIP.

A run accepts 1–200 facilities. The cap is 200 rather than unlimited because the runner is intentionally a single sequential worker: it walks facilities one at a time inside one 15-minute Lambda, accumulates one CSV per facility, and packages them into one bounded in-memory ZIP delivered through a single API request. 200 is the largest fan-out that keeps the worst-case run comfortably within the Lambda timeout, the ZIP/archive size limit, and the request/response payload limits, without changing the sequential architecture. Raising it further would require a different execution model (for example, parallel or fan-out workers), which this POC does not adopt.

Each facility produces `<UID>.csv`; all CSVs are packaged as `outputs/<report-id>/<run-id>.zip`. CSV is UTF-8, comma-delimited, and CRLF-terminated. Sections are sorted by section `seq` and rendered side by side as independent two-column blocks. Shorter sections are padded with two empty cells. Zero is written as `0`, never blank. Downstream Excel VLOOKUPs depend on this shape. The customer golden CSV is pending and may adjust the formatter after comparison.

Downloads use only the authenticated backend, never presigned URLs. Each successful download audits only JWT `sub`, run ID, and timestamp.

### Seed and migrate definitions

After deployment, seed the canonical prototype through the same DynamoDB import path:

```bash
uv run python tools/seed_report.py \
  --table <ReportsCatalogTableName> \
  --region <region> \
  --profile <approved-profile>
```

The tool is idempotent for identical content and requires explicit `--overwrite` for reviewed drift. To migrate old S3 definitions once, add `--migrate-bucket <old-bucket> --migrate-prefix definitions/`; each object is validated and imported through the same catalog API.

Reports routes include:

- `GET /api/reports`, `POST /api/reports/import`
- `GET /api/reports/{id}`, `GET /api/reports/{id}/export`, `GET /api/reports/{id}/history?limit=50`
- `POST /api/reports/{id}/sections`
- `POST /api/reports/{id}/sections/{sseq}/rows`
- `PUT|DELETE /api/reports/{id}/sections/{sseq}/rows/{rseq}`
- `GET|POST /api/reports/{id}/runs`
- `GET /api/runs/{runId}`, `GET /api/runs/{runId}/download`
- `GET /api/facilities`, `POST /api/query-test`

# Deployment

Full steps are in **[DEPLOYMENT.md](DEPLOYMENT.md)** — prerequisites, configuration, first user, loading data, Dashboards, verification, and the underlying CDK commands for reference. `deploy.sh` is the only supported way to deploy. The short version:

```bash
git clone https://github.com/cal-poly-dxhub/manifest-medex-data-analysis.git
cd manifest-medex-data-analysis
cp config.yaml.sample config.yaml     # set account and region
./deploy.sh                           # validate, bootstrap if needed, deploy
```

Then create the first Cognito user and upload a file to `incoming/hl7/` or `incoming/ccda/` as described there.

**Deploying into your own VPC.** Set `vpc_id`, `subnet_ids`, `route_table_ids`, and `availability_zones` in `config.yaml` and the stack uses your private subnets instead of creating a VPC. Give the stack **dedicated subnets on their own route table**: it then creates its own S3 and DynamoDB gateway endpoints without colliding with existing ones, and its traffic is never subject to another workload's endpoint policy. `deploy.sh` detects any endpoints (S3, DynamoDB, SQS, RDS Data API, Lambda, ECR API, ECR Docker, CloudWatch Logs) that already exist in the VPC and reuses them; if those carry restrictive endpoint policies, this stack's resources must be added to them. Detection happens only in `deploy.sh`: running `cdk deploy` directly into a VPC that already has any of these endpoints fails partway through and rolls back, unless you pass `existing_endpoints` yourself. Details, including the exact ARNs to add, are in DEPLOYMENT.md under "Deploying into an existing VPC".

# Development tools

The `tools/` directory is development-only and excluded from Lambda assets.

## Generate the HL7 naming dictionary

```bash
make hl7-dictionary
```

This command derives a compact HL7 v2.6 field/component naming table from `hl7apy` and writes `tools/hl7_dictionary.json`. The JSON is ignored by Git, not consumed by the runtime parser, and safe to delete and regenerate.

HL7 v2.6 is used because the delivered dashboard paths expect CWE components for OBR-4, OBX-3, and PV2-3; these fields use CE in HL7 v2.5/2.5.1. Inspect the cross-version comparison with:

```bash
uv run python tools/probe_hl7_versions.py
```

## Validate delivered query paths

By default, parity validation reads the sibling project directory:

```text
../customer_delivery/PrismInfoFor AWS-HL7 DSG Dashboard
```

Run:

```bash
make hl7-parity
```

Override the location without editing source:

```bash
make hl7-parity HL7_QUERY_DIR="/path/to/HL7-dashboard-query-files"
```

The validator fails if the directory is absent, contains no `.txt` files, has a field-label mismatch, or has a required composite-component mismatch. It builds the dictionary in memory on every run, so it cannot pass against stale generated JSON.

These query artifacts may be customer-sensitive and are intentionally outside the Git repository. Do not add them to source control or paste their contents into logs, issues, or pull requests.

# Operations and troubleshooting

## Retry and failure behavior

The ingestion workers delete only the messages their handler reports as processed (HL7 receives up to ten per batch, CCDA one). Malformed or oversized input, permanent OpenSearch rejection, and Aurora failures are retried by SQS. After five receives, the record moves to its format-specific DLQ. Writes happen in a fixed order per chunk: parsed S3, then Aurora, then the search index. A document is therefore never searchable without its Aurora row; if indexing fails, the explorer already lists it and the retry indexes it.

A sanitized error object is attempted for every failure, but failure reporting is not allowed to expose raw content, keys, document IDs, identifiers, clinical values, SQL parameters, or raw OpenSearch responses.

## Monitoring

Review these signals together:

- HL7 and CCDA worker logs (`/ecs/<stack>-hl7-worker`, `/ecs/<stack>-ccda-worker`): `batch_failed` and `receive_failed` events; `visibility_extended` shows a long file still being processed.
- With the intake API: its log group (`/ecs/<stack>-intake`: `intake_accepted` and `intake_rejected` events with status codes, sizes, and a hashed message reference, never bodies or identifiers), the load balancer's 4xx/5xx and target-health metrics, and the intake service's running task count.
- ECS running task counts (Container Insights) and Aurora `ServerlessDatabaseCapacity`.
- Queue age and visible-message counts.
- DLQ visible-message counts.
- KMS-encrypted worker, Lambda, and VPC flow logs.
- Parsed S3 object versions.
- OpenSearch indexing results.
- Aurora Data API errors and metadata rows.

The stack creates CloudWatch alarms for queue age, DLQ content, and workers at maximum tasks for each format, plus the reindex queue and Aurora capacity. There are no alarms for the intake API yet. Alarm notification actions are not configured; connect them to an approved notification or incident-management path before production use.

## Common problems

### Local synthesis uses Docker unexpectedly

Local bundling requires installed `hl7==0.4.5` and `defusedxml==0.7.1` distributions. Run `make install`. If exact packages are unavailable, CDK falls back to the Python 3.14 ARM64 Docker bundling image.

### Query parity reports a missing directory or zero files

Pass the actual artifact location explicitly:

```bash
make hl7-parity HL7_QUERY_DIR="/absolute/path/to/query-directory"
```

The directory must contain at least one `.txt` query file. An empty scan is an error, not a successful validation.

### A valid object is not processed

Confirm that:

- The object was created after deployment.
- The key starts with `incoming/hl7/` or `incoming/ccda/`.
- HL7 uses `.hl7` or `.txt`; CCDA uses `.xml`.
- The EventBridge rule target and corresponding SQS queue are healthy.
- The object is under the lane's size limit (HL7 512 MiB, CCDA 110 MiB). An oversized file fails with `failureCategory: object_too_large`; its error record shows `objectBytes` and `maxObjectBytes`.
- In an existing VPC, indexing failures with `httpStatus: 401` almost always mean DNS: the OpenSearch Serverless hostname resolves to a public address. See DEPLOYMENT.md, "DNS requirement for existing VPCs".
- The format's ECS service has running tasks. If tasks keep stopping, check the service events: `CannotPullContainerError` means the ECR or S3 endpoint path is blocked, and a placeholder image means the stack was deployed without `deploy.sh`.

### OpenSearch indexing fails for one large document

The application limits raw objects per lane (HL7 512 MiB, CCDA 110 MiB) and bulk requests to approximately 5 MiB, but one projected document may still exceed an OpenSearch request limit when sent alone. Such a record remains retryable and eventually reaches the DLQ. Test limits with synthetic data and revise the indexing model before production if needed.

### Deployment configuration is rejected

`src/config.py` intentionally rejects unsafe combinations, including:

- Production without termination protection.
- Only one of `account` and `region`.
- Public Dashboards outside development.
- Public Dashboards without an explicit role.
- A Dashboard role from a different account.
- Invalid Fargate CPU/memory pairs, `min_tasks` above `max_tasks`, or Aurora ACU values that are out of order or not multiples of 0.5.
- `enable_intake` without `intake_source_cidrs` or `intake_certificate_arn`; a source range that is not private IPv4 or is wider than `/16`; an `intake_sender_ids` list that is empty, longer than five, repeats a sender, or has a name that is not lowercase letters, digits, and hyphens.

Correct the context values rather than bypassing validation.

## Known limitations

**Parsing and data**

- The HL7 `ROOT` projection is not a complete HL7 message representation.
- The CCDA `CD` projection is not a complete clinical-document representation.
- No HL7 message-profile or conformance validation is implemented.
- No CCDA XSD, Schematron, or template-conformance validation is implemented.
- Old versions are not rejected: HL7 below v2.2 and CCDA documents before R2 are parsed like any other input.
- Matched customer source/output parity testing has not been established.
- HL7 timestamps without an offset are interpreted as UTC.
- Duplicates are collapsed only within one file. Document IDs include the S3 key, so the same message in two files, or a file re-uploaded under a different key, becomes two documents.
- HL7 files and multi-document CCDA files must be UTF-8.
- Existing raw objects are not backfilled automatically.
- Some Prism top-level fields follow a chosen definition rather than a confirmed Prism one: `patientFullId` (`id^authority`), `sourceMessageType` (`HL7V2`/`CCDA`), `messageStatus` (`PROCESSED`), `clinicalTime` (message or document time), and `createdTime`/`updatedTime` (time of this write, so a re-sent message gets a new `createdTime`). Prism-internal key fields are not produced.
- Documents indexed before parser 1.1.0 lack the Prism top-level fields until their raw files are processed again; parsed-zone reingestion restores them unchanged. In an index created before 1.1.0, a field that was already mapped dynamically keeps that type (for example envelope strings as `text` in the CCDA index).

**Ingestion and scale**

- One file is processed by one worker. A very large file is not split across workers, so it takes longer than the same messages spread over several files.
- One batch is held for at most 15 minutes. A file that takes longer (only plausible near the 512 MiB HL7 limit, or under heavy throttling) is redelivered and processed again with the same document IDs, and after five such attempts it lands in the DLQ. Measure the largest real files and raise `INGESTION_MAX_PROCESSING_SECONDS` in `src/stack.py` if needed.
- Known failures are retried for about 2.5 minutes (five attempts) before the DLQ. Longer outages of OpenSearch or Aurora move messages to the DLQ, from which they must be redriven.
- CCDA memory: a ~100 MB CCDA needs about 1.6 GB inside a worker (measured). Four at once fit the 8 GB task with modest margin; anything larger than MX's stated 100 MB maximum is rejected at 110 MiB. If a task is ever stopped for memory, its messages are retried. If very large CCDAs arrive together often, set `ccda_task_cpu: 2048` with `ccda_task_memory: 12288` (12 GB needs 2 vCPU on Fargate), or `ccda_workers: 3`.
- One projected document can still exceed an OpenSearch request limit on its own (see Common problems).
- Throughput is ultimately bounded by the account's OpenSearch Serverless capacity limit and `aurora_max_acu`, not only by worker count.
- Capacity and cost have not been validated against production traffic.

**Intake API (optional)**

- Up to five senders, one API key each. A bearer API key is weaker than mutual TLS (the recommended upgrade). Rotating a sender's key needs that sender to switch at the same time, since each sender has only one valid key (other senders are unaffected).
- One content entry is ingested per request: `PROCESSED` when present, otherwise `RAW`. When both are sent, the reports describe the sender's processed copy rather than the original source message; the `RAW` entry is kept only in the request archive.
- A `200` response means the message was stored, not that it parsed. Parse failures afterwards are not reported back to the sender; they appear in the error bucket, worker logs, and DLQ.
- Only `POST /prism/ods/clinical-message` (and `/clinical-message`) and an authenticated status check are implemented; other Prism endpoints are not.
- Requests are capped at `intake_max_request_mb` (150 MB). The load balancer accepts chunked uploads and forwards them with a `Content-Length`; a client connecting to the service directly (bypassing it) must send `Content-Length`. Each request reserves three times its size from a per-task budget of one third of the task memory (about 1.3 GiB at the default 4 GB), so a task handles roughly four 100 MB requests at once; others wait up to 30 seconds, then get `503` ("Busy, retry later"). Validation and decoding run on a small dedicated thread lane (3 per vCPU, since that work holds Python's GIL) and the S3 writes on a separate one (16, matched to the S3 connection pool); a request that waits more than 30 seconds for either is also shed with `503` and `Retry-After`. Throughput beyond one task comes from more tasks, not more threads.
- Envelope fields (patient IDs, MPI ID, facility, and the rest) are merged into the parsed JSON and the search index, not into the Aurora `document_metadata` table, so the explorer's SQL console cannot filter on them. Files dropped directly into S3 get the patient and message fields read from the content (see Prism top-level fields), but not envelope-only ones such as the MPI ID.
- Free-form `otherAttributes` over 200 values or 5 levels are dropped.
- A re-sent message replaces the earlier one in the order the workers finish them, not the order they were sent. If the first copy fails and its retry finishes after the re-send, the older content wins. Re-send again to correct it.
- The request archive keeps a full copy of every accepted request, including PHI, for `intake_archive_retention_days` (90).
- The load balancer is internal: senders need a private network path (VPN, Direct Connect, or transit gateway) and a DNS name for its certificate. A self-signed certificate is for testing only.
- No intake-specific CloudWatch alarms, WAF, or per-sender rate limiting.

**Security and operations**

- Alarm notification actions are not configured.
- Aurora credential rotation requires an explicitly approved maintenance process.
- Explorer authentication does not segment records by tenant or facility; all user-pool members can read all documents.
- The SQL console intentionally uses the generated Aurora administrative secret; authenticated SQL can modify or destroy database objects and data.
- Production identity federation and WAF policy have not been validated against production requirements.
- Changes made outside CDK to resources the stack owns are not tracked and can be overwritten on the next deploy. Make changes in `config.yaml` or the CDK code instead.

# Data and security rules

- Do not commit customer files, clinical data, identifiers, credentials, certificates, or full local synthetic corpora.
- Do not log raw HL7, XML, clinical values, S3 keys, patient identifiers, SQL parameters, or raw backend responses. Document IDs may appear only in the required, access-controlled explorer body-read audit event alongside JWT `sub`, variant, and timestamp; do not add them to general request, error, or access logs.
- Do not place PHI in S3 keys, SQS attributes, tags, metrics, alarms, or diagnostics.
- Use synthetic, non-PHI data for development, tests, parity demonstrations, and smoke checks.
- Use least-privilege AWS credentials and approved profiles.
- Do not disable production termination protection, deletion protection, encryption, versioning, or retained storage without explicit review.
- Do not deploy, backfill, delete retained data, or rotate credentials without explicit approval and a rollback/recovery plan.

# Support

For any queries or issues, please contact:
- Darren Kraker, Sr. Solutions Architect - dkraker@amazon.com
- Shrey Shah, Student Developer - sshah84@calpoly.edu

# License

This project is licensed under the [MIT License](./LICENSE).

---

# Collaboration

Thanks for your interest in our solution. Having specific examples of replication and usage allows us to continue to grow and scale our work. If you clone or use this repository, kindly shoot us a quick email to let us know you are interested in this work!

# Disclaimers

**Customers are responsible for making their own independent assessment of the information in this document.**

**This document:**
(a) is for informational purposes only, (b) references AWS product offerings and practices, which are subject to change without notice, (c) does not create any commitments or assurances from AWS and its affiliates, suppliers or licensors. AWS products or services are provided "as is" without warranties, representations, or conditions of any kind, whether express or implied. The responsibilities and liabilities of AWS to its customers are controlled by AWS agreements, and this document is not part of, nor does it modify, any agreement between AWS and its customers, and (d) is not to be considered a recommendation or viewpoint of AWS.

Additionally, you are solely responsible for testing, security and optimizing all code and assets on GitHub repo, and all such code and assets should be considered: (a) as-is and without warranties or representations of any kind, (b) not suitable for production environments, or on production or other critical data, and (c) to include shortcuts in order to support rapid prototyping such as, but not limited to, relaxed authentication and authorization and a lack of strict adherence to security best practices.

All work produced is open source. More information can be found in the GitHub repo.
