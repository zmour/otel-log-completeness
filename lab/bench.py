# SPDX-License-Identifier: Apache-2.0
"""Cost of the component: time per emit, and bytes added to an OTLP record."""

import statistics
import time

from opentelemetry.exporter.otlp.proto.common.log_encoder import encode_logs
from opentelemetry.sdk.logs import LoggerProvider, LogRecordProcessor
from opentelemetry.sdk.resources import Resource

from otel_log_completeness import SequenceLogRecordProcessor

N, RESOURCE = 50_000, Resource.create({"service.name": "bench"})


class Sink(LogRecordProcessor):
    last = None

    def on_emit(self, log_record):
        self.last = log_record

    def shutdown(self, *a, **k):
        pass

    def force_flush(self, *a, **k):
        return True


def run(wrap):
    sink = Sink()
    provider = LoggerProvider(resource=RESOURCE, shutdown_on_exit=False)
    processor = SequenceLogRecordProcessor(sink, RESOURCE) if wrap else sink
    provider.add_log_record_processor(processor)
    logger = provider.get_logger("bench")
    start = time.perf_counter()
    for _ in range(N):
        logger.emit(body="Failed password for user1", attributes={"event.id": "dc01-1"})
    elapsed = (time.perf_counter() - start) / N * 1e6
    size = encode_logs([sink.last]).ByteSize()
    provider.shutdown()
    return elapsed, size


run(True)
plain, stamped = [run(False) for _ in range(7)], [run(True) for _ in range(7)]
a, b = (statistics.median(x[0] for x in runs) for runs in (plain, stamped))
print(f"emit: {a:.1f} us without, {b:.1f} us with the component (+{b - a:.1f} us), median of 7 x {N}")
print(f"one record in OTLP protobuf, uncompressed: {plain[0][1]} -> {stamped[0][1]} bytes (+{stamped[0][1] - plain[0][1]})")
