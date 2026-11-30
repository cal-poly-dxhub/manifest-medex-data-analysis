"""Poll one format's ingestion queue and process batches with the existing handlers.

Each ECS task runs ``WORKERS`` processes. Ingestion is I/O-bound (S3, OpenSearch, Aurora),
so several processes share one vCPU and overlap their waits. Every process long-polls the
queue, wraps the received messages in the same ``{"Records": [...]}`` shape SQS delivers
to Lambda, calls the format handler, and deletes only the messages the handler reports as
processed. Failed ones are released back to the queue early with a backoff (10 s after the
first attempt, doubling, at most 2 minutes) and retried until the queue's redrive policy
moves them to the dead-letter queue.

Graceful shutdown: ECS sends SIGTERM before stopping a task (scale-in or deployment) and
SIGKILL after the container stop timeout. On SIGTERM every process stops polling, finishes
the batch it already holds, deletes what succeeded, and exits, so stopping a task does not
leave messages waiting for their visibility timeout.

Visibility timeout and heartbeat: the queue's visibility timeout (5 minutes) is only the
safety net for a worker that dies without reporting (out of memory, killed task, hang). One
SQS message is one source file, and a large HL7 batch can take longer than that, so while a
batch is being processed a background heartbeat renews its visibility three times per
timeout and SQS never hands the same file to a second worker mid-processing. The heartbeat
stops when the batch finishes, and gives up after MAX_PROCESSING_SECONDS (15 minutes) so a
stuck worker cannot hold a message: it then returns to the queue and is retried.

Environment:
    QUEUE_URL           queue to poll (required)
    FORMAT              hl7 | ccda (required); must match the handler's SOURCE_FORMAT
    WORKERS             processes per task (default 4)
    RECEIVE_BATCH_SIZE  messages per receive, 1-10 (default 10)
    VISIBILITY_TIMEOUT_SECONDS  the queue's visibility timeout (default 300)
    MAX_PROCESSING_SECONDS      longest a batch is held before it is retried (default 900)

Logs contain counts and error types only, never message bodies, keys, or exception text.
"""

from __future__ import annotations

import json
import logging
import multiprocessing
import os
import signal
import sys
import threading
import time
from collections.abc import Callable
from multiprocessing.synchronize import Event as EventType
from typing import Any, Protocol

LOGGER = logging.getLogger("ingestion_worker")
WAIT_SECONDS = 20
ERROR_BACKOFF_SECONDS = 5
SUPERVISOR_POLL_SECONDS = 2
# Must equal the queue's visibility timeout (the stack passes it as VISIBILITY_TIMEOUT_SECONDS).
# It only matters when a worker dies without saying so (out of memory, killed task, hang):
# its messages reappear after this long. Known failures are released much sooner (below).
DEFAULT_VISIBILITY_TIMEOUT_SECONDS = 300
# The heartbeat renews a batch's visibility while it is still being processed, three times
# per timeout, so a single slow or failed renewal never lets the batch reappear early.
HEARTBEAT_FRACTION = 3
# A batch is never held longer than this: a worker stuck past it gives its messages back.
DEFAULT_MAX_PROCESSING_SECONDS = 15 * 60
# Known failures (for example OpenSearch throttling) are returned to the queue early:
# 10 s after the first failed attempt, doubling each attempt, at most 2 minutes.
RETRY_BASE_SECONDS = 10
RETRY_MAX_SECONDS = 120
FORMATS = frozenset({"hl7", "ccda"})

Handler = Callable[[dict[str, Any], Any], dict[str, list[dict[str, str]]]]


class _SqsClient(Protocol):
    def receive_message(self, **kwargs: Any) -> dict[str, Any]: ...

    def delete_message_batch(self, **kwargs: Any) -> dict[str, Any]: ...

    def change_message_visibility_batch(self, **kwargs: Any) -> dict[str, Any]: ...


class _VisibilityHeartbeat:
    """Keep received messages invisible to other consumers while they are processed."""

    def __init__(
        self,
        sqs: _SqsClient,
        queue_url: str,
        messages: list[dict[str, Any]],
        *,
        visibility_timeout: int = DEFAULT_VISIBILITY_TIMEOUT_SECONDS,
        interval: float | None = None,
        max_seconds: float = DEFAULT_MAX_PROCESSING_SECONDS,
    ) -> None:
        self._sqs = sqs
        self._queue_url = queue_url
        self._entries = [
            {
                "Id": str(index),
                "ReceiptHandle": message["ReceiptHandle"],
                "VisibilityTimeout": visibility_timeout,
            }
            for index, message in enumerate(messages)
        ]
        self._interval = (
            interval if interval is not None else visibility_timeout / HEARTBEAT_FRACTION
        )
        self._max_seconds = max_seconds
        self._done = threading.Event()
        self._thread = threading.Thread(target=self._run, name="visibility-heartbeat", daemon=True)
        self.extensions = 0

    def __enter__(self) -> _VisibilityHeartbeat:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._done.set()
        self._thread.join()

    def _run(self) -> None:
        started = time.monotonic()
        while not self._done.wait(self._interval):
            if time.monotonic() - started >= self._max_seconds:
                _log("visibility_heartbeat_stopped", messages=len(self._entries))
                return
            try:
                self._sqs.change_message_visibility_batch(
                    QueueUrl=self._queue_url, Entries=self._entries
                )
                self.extensions += 1
                _log("visibility_extended", messages=len(self._entries), extensions=self.extensions)
            except Exception as error:
                # A failed extension is not fatal: the batch keeps processing, and at worst
                # the message becomes visible again and is retried (writes are idempotent).
                _log("visibility_extend_failed", errorType=type(error).__name__)


class WorkerConfigError(ValueError):
    """Raised when the worker environment is incomplete or invalid."""


def load_handler(source_format: str) -> Handler:
    """Import the format handler lazily so each process builds its own clients."""
    if source_format == "ccda":
        from src.ccda_handler import handler as ccda_handler

        return ccda_handler
    from src.hl7_handler import handler as hl7_handler

    return hl7_handler


def read_settings(environ: dict[str, str]) -> dict[str, Any]:
    """Validate the worker environment and return typed settings."""
    queue_url = environ.get("QUEUE_URL", "")
    source_format = environ.get("FORMAT", "")
    if not queue_url:
        msg = "QUEUE_URL is required"
        raise WorkerConfigError(msg)
    if source_format not in FORMATS:
        msg = f"FORMAT must be one of {sorted(FORMATS)}"
        raise WorkerConfigError(msg)
    try:
        workers = int(environ.get("WORKERS", "4"))
        batch_size = int(environ.get("RECEIVE_BATCH_SIZE", "10"))
    except ValueError:
        msg = "WORKERS and RECEIVE_BATCH_SIZE must be integers"
        raise WorkerConfigError(msg) from None
    if workers < 1:
        msg = "WORKERS must be at least 1"
        raise WorkerConfigError(msg)
    if not 1 <= batch_size <= 10:
        msg = "RECEIVE_BATCH_SIZE must be between 1 and 10"
        raise WorkerConfigError(msg)
    try:
        visibility_timeout = int(
            environ.get("VISIBILITY_TIMEOUT_SECONDS", str(DEFAULT_VISIBILITY_TIMEOUT_SECONDS))
        )
        max_processing = int(
            environ.get("MAX_PROCESSING_SECONDS", str(DEFAULT_MAX_PROCESSING_SECONDS))
        )
    except ValueError:
        msg = "VISIBILITY_TIMEOUT_SECONDS and MAX_PROCESSING_SECONDS must be integers"
        raise WorkerConfigError(msg) from None
    if not 30 <= visibility_timeout <= 43_200:
        msg = "VISIBILITY_TIMEOUT_SECONDS must be between 30 and 43200"
        raise WorkerConfigError(msg)
    if not visibility_timeout <= max_processing <= 43_200:
        msg = "MAX_PROCESSING_SECONDS must be between the visibility timeout and 43200"
        raise WorkerConfigError(msg)
    return {
        "queue_url": queue_url,
        "format": source_format,
        "workers": workers,
        "batch_size": batch_size,
        "visibility_timeout": visibility_timeout,
        "max_processing": max_processing,
    }


def _log(event: str, **fields: Any) -> None:
    LOGGER.info(json.dumps({"event": event, **fields}, separators=(",", ":"), sort_keys=True))


def _to_event(messages: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "Records": [
            {
                "messageId": message["MessageId"],
                "receiptHandle": message["ReceiptHandle"],
                "body": message["Body"],
                "attributes": message.get("Attributes", {}),
            }
            for message in messages
        ]
    }


def retry_delay(receive_count: int) -> int:
    """Seconds before a failed message is offered again: 10, 20, 40, 80, then 120."""
    attempt = max(1, receive_count)
    return int(min(RETRY_MAX_SECONDS, RETRY_BASE_SECONDS * 2 ** (attempt - 1)))


def _release_for_retry(sqs: _SqsClient, queue_url: str, messages: list[dict[str, Any]]) -> None:
    """Return failed messages to the queue after a short backoff instead of the full timeout.

    The receive count is unchanged by this, so the dead-letter limit still applies. If the
    call fails the messages simply reappear when their visibility timeout expires.
    """
    entries = []
    for index, message in enumerate(messages):
        try:
            count = int(message.get("Attributes", {}).get("ApproximateReceiveCount", "1"))
        except ValueError:
            count = 1
        entries.append(
            {
                "Id": str(index),
                "ReceiptHandle": message["ReceiptHandle"],
                "VisibilityTimeout": retry_delay(count),
            }
        )
    try:
        sqs.change_message_visibility_batch(QueueUrl=queue_url, Entries=entries)
        _log(
            "retry_scheduled",
            messages=len(entries),
            delaysSeconds=sorted({entry["VisibilityTimeout"] for entry in entries}),
        )
    except Exception as error:
        _log("retry_schedule_failed", errorType=type(error).__name__, messages=len(entries))


def process_once(
    sqs: _SqsClient,
    handler: Handler,
    *,
    queue_url: str,
    batch_size: int,
    visibility_timeout: int = DEFAULT_VISIBILITY_TIMEOUT_SECONDS,
    max_processing: int = DEFAULT_MAX_PROCESSING_SECONDS,
) -> tuple[int, int]:
    """Receive one batch, process it, delete the successes, and release the failures early.

    Returns (ok, failed).
    """
    response = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=batch_size,
        WaitTimeSeconds=WAIT_SECONDS,
        AttributeNames=["ApproximateReceiveCount"],
    )
    messages: list[dict[str, Any]] = response.get("Messages", [])
    if not messages:
        return 0, 0
    try:
        with _VisibilityHeartbeat(
            sqs,
            queue_url,
            messages,
            visibility_timeout=visibility_timeout,
            max_seconds=max_processing,
        ):
            result = handler(_to_event(messages), None)
    except Exception as error:
        # The whole batch failed; offer it again after a short backoff.
        _log("batch_failed", errorType=type(error).__name__, messages=len(messages))
        _release_for_retry(sqs, queue_url, messages)
        return 0, len(messages)
    failed_ids = {item["itemIdentifier"] for item in result.get("batchItemFailures", [])}
    done = [
        {"Id": str(index), "ReceiptHandle": message["ReceiptHandle"]}
        for index, message in enumerate(messages)
        if message["MessageId"] not in failed_ids
    ]
    if done:
        sqs.delete_message_batch(QueueUrl=queue_url, Entries=done)
    failed = [message for message in messages if message["MessageId"] in failed_ids]
    if failed:
        _release_for_retry(sqs, queue_url, failed)
    return len(done), len(failed)


def run_loop(
    sqs: _SqsClient,
    handler: Handler,
    *,
    queue_url: str,
    batch_size: int,
    stop: EventType,
    visibility_timeout: int = DEFAULT_VISIBILITY_TIMEOUT_SECONDS,
    max_processing: int = DEFAULT_MAX_PROCESSING_SECONDS,
) -> None:
    """Poll until ``stop`` is set; a batch already received always finishes first."""
    processed = 0
    while not stop.is_set():
        try:
            ok, failed = process_once(
                sqs,
                handler,
                queue_url=queue_url,
                batch_size=batch_size,
                visibility_timeout=visibility_timeout,
                max_processing=max_processing,
            )
        except Exception as error:
            # SQS or network errors: back off and keep polling rather than exiting.
            _log("receive_failed", errorType=type(error).__name__)
            stop.wait(ERROR_BACKOFF_SECONDS)
            continue
        if ok or failed:
            processed += ok
            _log("batch_processed", ok=ok, failed=failed, total=processed)
    _log("worker_stopped", total=processed)


def _worker_main(settings: dict[str, Any], stop: EventType) -> None:
    # The supervisor owns SIGTERM; workers only watch the shared stop event.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _configure_logging()
    import boto3  # type: ignore[import-not-found]

    run_loop(
        boto3.client("sqs"),
        load_handler(settings["format"]),
        queue_url=settings["queue_url"],
        batch_size=settings["batch_size"],
        stop=stop,
        visibility_timeout=settings["visibility_timeout"],
        max_processing=settings["max_processing"],
    )


def _configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(processName)s %(message)s", force=True)


def supervise(settings: dict[str, Any]) -> int:
    """Start the worker processes and keep them alive until SIGTERM; return an exit code."""
    stop = multiprocessing.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        _log("shutdown_requested")
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    processes = [
        multiprocessing.Process(target=_worker_main, args=(settings, stop), name=f"w{index}")
        for index in range(settings["workers"])
    ]
    for process in processes:
        process.start()
    _log("worker_started", format=settings["format"], workers=settings["workers"])
    while not stop.is_set():
        if any(not process.is_alive() for process in processes):
            # A crashed process means the task is unhealthy; exit so ECS replaces it.
            _log("worker_process_exited")
            stop.set()
            for process in processes:
                process.join(timeout=WAIT_SECONDS + 5)
            return 1
        time.sleep(SUPERVISOR_POLL_SECONDS)
    for process in processes:
        process.join()
    return 0


def main() -> int:
    _configure_logging()
    try:
        settings = read_settings(dict(os.environ))
    except WorkerConfigError as error:
        _log("worker_config_invalid", reason=str(error))
        return 2
    return supervise(settings)


if __name__ == "__main__":
    sys.exit(main())
