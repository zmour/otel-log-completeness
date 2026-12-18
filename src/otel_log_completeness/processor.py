# SPDX-License-Identifier: Apache-2.0
"""Numbers every log record before it can be lost, and announces the last number."""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid
import weakref

from opentelemetry.logs import LogRecord, SeverityNumber
from opentelemetry.sdk.logs import LogRecordProcessor, ReadWriteLogRecord
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.util.instrumentation import InstrumentationScope

from .names import CHECKPOINT_EVENT, END, LAST_NUMBER, NUMBER, STREAM_ID

_logger = logging.getLogger(__name__)
_SCOPE = InstrumentationScope("otel_log_completeness", "0.1.0")


class SequenceLogRecordProcessor(LogRecordProcessor):
    """Wraps the processor that exports (usually ``BatchLogRecordProcessor``).

    ``checkpoint_processor`` sends checkpoints on their own path, so that a full
    log queue cannot take the checkpoint down with it. It defaults to the same path.
    """

    def __init__(
        self,
        next_processor: LogRecordProcessor,
        resource: Resource,
        checkpoint_interval: float = 60.0,
        checkpoint_processor: LogRecordProcessor | None = None,
    ):
        if checkpoint_interval <= 0:
            raise ValueError("checkpoint_interval must be positive")
        self._next = next_processor
        self._checkpoints = checkpoint_processor or next_processor
        self._resource = resource
        self._interval = checkpoint_interval
        self._start_stream()
        if hasattr(os, "register_at_fork"):
            ref = weakref.WeakMethod(self._start_stream)

            def _after_fork() -> None:
                if restart := ref():
                    restart()

            os.register_at_fork(after_in_child=_after_fork)

    def _start_stream(self) -> None:
        # Also runs in a forked child: sharing the parent's stream would reuse its numbers.
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._stream_id = uuid.uuid4().hex
        self._last = 0
        self._thread = threading.Thread(target=self._run, name="OtelLogCheckpoint", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        stop = self._stop
        while not stop.wait(self._interval):
            self._checkpoint()

    def on_emit(self, log_record: ReadWriteLogRecord) -> None:
        with self._lock:
            self._last += 1
            number, stream_id = self._last, self._stream_id
        attributes = log_record.log_record.attributes
        attributes[STREAM_ID] = stream_id
        attributes[NUMBER] = number
        self._next.on_emit(log_record)

    def enabled(self, **kwargs) -> bool:
        return self._next.enabled(**kwargs)

    def _checkpoint(self, end: bool = False) -> None:
        with self._lock:
            attributes = {STREAM_ID: self._stream_id, LAST_NUMBER: self._last}
        if end:
            attributes[END] = True
        now = time.time_ns()
        try:
            self._checkpoints.on_emit(
                ReadWriteLogRecord(
                    log_record=LogRecord(
                        timestamp=now,
                        observed_timestamp=now,
                        severity_number=SeverityNumber.INFO,
                        body=CHECKPOINT_EVENT,
                        event_name=CHECKPOINT_EVENT,
                        attributes=attributes,
                    ),
                    resource=self._resource,
                    instrumentation_scope=_SCOPE,
                )
            )
        except Exception:  # a failed checkpoint must never stop the next ones
            _logger.exception("Could not emit the completeness checkpoint")

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        return self._next.force_flush(timeout_millis)

    def shutdown(self, timeout_millis: float = 30_000, **kwargs) -> None:
        if self._stop.is_set():
            return
        self._stop.set()
        self._thread.join(timeout_millis / 1000)
        self._checkpoint(end=True)
        self._next.shutdown(timeout_millis=timeout_millis, **kwargs)
        if self._checkpoints is not self._next:
            self._checkpoints.shutdown(timeout_millis=timeout_millis, **kwargs)
