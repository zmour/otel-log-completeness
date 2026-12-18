# SPDX-License-Identifier: Apache-2.0
import os
import threading

import pytest
from google.protobuf.json_format import MessageToJson
from opentelemetry.exporter.otlp.proto.common._log_encoder import encode_logs
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import LogRecordExporter, LogRecordExportResult, SimpleLogRecordProcessor
from opentelemetry.sdk.resources import Resource

from otel_log_completeness import SequenceLogRecordProcessor
from otel_log_completeness.names import CHECKPOINT_EVENT, NUMBER, STREAM_ID
from otel_log_completeness.verify import build_report

RESOURCE = Resource.create({"service.name": "dc01"})


class Memory(LogRecordExporter):
    def __init__(self):
        self.lines, self.records, self.fail = [], [], False

    def export(self, batch):
        if self.fail:
            raise RuntimeError("backend down")
        self.records.extend(r.log_record for r in batch)
        self.lines.append(MessageToJson(encode_logs(batch), indent=None))
        return LogRecordExportResult.SUCCESS

    def shutdown(self, *args, **kwargs):
        pass

    def force_flush(self, *args, **kwargs):
        return True


def setup(interval=60.0):
    memory = Memory()
    processor = SequenceLogRecordProcessor(SimpleLogRecordProcessor(memory), RESOURCE, interval)
    provider = LoggerProvider(resource=RESOURCE, shutdown_on_exit=False)
    provider.add_log_record_processor(processor)
    return memory, processor, provider


def test_clean_run_is_complete_and_keeps_user_data():
    memory, _, provider = setup()
    for i in range(5):
        provider.get_logger("t").emit(body=f"login {i}", attributes={"user": "ali"})
    provider.shutdown()
    stream = build_report(memory.lines)["streams"][0]
    assert (stream["verdict"], stream["expected"], stream["source"]) == ("COMPLETE", 5, "dc01")
    first = memory.records[0]
    assert first.body == "login 0" and first.attributes["user"] == "ali" and first.attributes[NUMBER] == 1


def test_numbers_are_unique_across_threads():
    memory, _, provider = setup()
    logger = provider.get_logger("t")
    threads = [threading.Thread(target=lambda: [logger.emit(body="x") for _ in range(500)]) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    provider.shutdown()
    stream = build_report(memory.lines)["streams"][0]
    assert (stream["verdict"], stream["received"], stream["duplicates"]) == ("COMPLETE", 4000, 0)


def test_idle_stream_still_sends_checkpoints():
    memory, processor, provider = setup(interval=0.02)
    deadline = threading.Event()
    deadline.wait(0.3)
    assert any(r.event_name == CHECKPOINT_EVENT for r in memory.records)
    provider.shutdown()


def test_failed_checkpoint_does_not_stop_the_next_ones():
    memory, processor, provider = setup()
    memory.fail = True
    processor._checkpoint()
    memory.fail = False
    processor._checkpoint()
    assert len(memory.records) == 1
    provider.shutdown()


def test_shutdown_twice_sends_one_end():
    memory, processor, _ = setup()
    processor.shutdown()
    processor.shutdown()
    assert len(memory.records) == 1


def test_rejects_bad_interval():
    with pytest.raises(ValueError):
        SequenceLogRecordProcessor(SimpleLogRecordProcessor(Memory()), RESOURCE, 0)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_fork_starts_a_new_stream():
    memory, processor, provider = setup()
    provider.get_logger("t").emit(body="parent")
    parent = memory.records[0].attributes[STREAM_ID]
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:
        provider.get_logger("t").emit(body="child")
        record = memory.records[-1].attributes
        os.write(write, f"{record[STREAM_ID]} {record[NUMBER]}".encode())
        os._exit(0)
    os.waitpid(pid, 0)
    child_stream, child_number = os.read(read, 200).decode().split()
    assert child_stream != parent and child_number == "1"
    provider.shutdown()


def test_attribute_limit_gives_a_false_alarm_never_a_false_complete():
    memory, _, provider = setup()
    provider.get_logger("t").emit(body="x", attributes={f"k{i}": i for i in range(128)})
    provider.shutdown()
    report = build_report(memory.lines)
    assert sum(key.startswith("k") for key in memory.records[0].attributes) == 128
    assert report["streams"][0]["verdict"] == "LOSS" and report["unnumbered_records"] == 1
