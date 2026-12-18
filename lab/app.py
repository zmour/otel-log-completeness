# SPDX-License-Identifier: Apache-2.0
"""Emits numbered logins with the OpenTelemetry SDK (default queue and batch settings).

Writes every event id to a ledger file before emitting it: this is the ground
truth, independent from the component under test, and it survives a kill -9.
"""

import argparse
import os
import time

from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor, SimpleLogRecordProcessor
from opentelemetry.sdk.resources import Resource

from otel_log_completeness import SequenceLogRecordProcessor

p = argparse.ArgumentParser()
p.add_argument("--endpoint", required=True)
p.add_argument("--ledger", required=True)
p.add_argument("--source", default="dc01")
p.add_argument("--count", type=int, required=True)
p.add_argument("--rate", type=float, default=0, help="events per second, 0 = as fast as possible")
p.add_argument("--checkpoint", type=float, default=1.0)
a = p.parse_args()

resource = Resource.create({"service.name": a.source})
provider = LoggerProvider(resource=resource)
provider.add_log_record_processor(
    SequenceLogRecordProcessor(
        BatchLogRecordProcessor(OTLPLogExporter(endpoint=a.endpoint)),
        resource,
        checkpoint_interval=a.checkpoint,
        checkpoint_processor=SimpleLogRecordProcessor(OTLPLogExporter(endpoint=a.endpoint)),
    )
)
logger = provider.get_logger("lab")
ledger = os.open(a.ledger, os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
start = time.monotonic()
for i in range(a.count):
    os.write(ledger, f"{a.source}-{i}\n".encode())
    logger.emit(body=f"Failed password for user{i % 50}", attributes={"event.id": f"{a.source}-{i}"})
    if a.rate:
        time.sleep(max(0, start + (i + 1) / a.rate - time.monotonic()))
provider.shutdown()
