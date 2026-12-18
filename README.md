# OTel Log Completeness

Did every security log reach the backend? This project lets you answer from the stored
logs alone, and says so openly when it cannot be proven.

- A processor for the OpenTelemetry Python SDK numbers each log record before any queue.
- It regularly sends a small **checkpoint**: "the last number I assigned is N".
- A verifier reads the stored logs and reports what is missing, per source.

Status: prototype, 0.1.0. Format and rules: [SPEC.md](SPEC.md).

## Why

- The OpenTelemetry Collector already has `signingprocessor` and `verifyprocessor`: by their
  public descriptions, they sign each record and check that it was not *changed*. This project
  looks at another question: is any record *missing*?
- Sequence numbers reveal a gap between two received records. They reveal nothing when the
  **end** of a stream is lost, because no later number arrives. Checkpoints close that case.
- Counting rows is not enough either: OTLP retries create duplicates that hide losses.

## Measured results

Real OpenTelemetry Python SDK 1.46.2 and OTLP/HTTP exporter, default queue and batch
settings, a test backend with injected faults. The truth comes from a separate ledger
written before each log is emitted. Source: [`lab/results.json`](lab/results.json).

| Scenario | Emitted | Truly lost | Row count says lost | Numbers alone find | With checkpoints | Verdict |
|---|---:|---:|---:|---:|---:|---|
| Clean run | 2,000 | 0 | 0 | 0 | 0 | `COMPLETE` |
| Backend stores duplicates after retries | 3,000 | 0 | -1,024 | 0 | 0 | `COMPLETE` |
| Burst of 20,000 logs, backend answers in 0.2 s | 20,000 | 16,928 | 16,928 | 16,928 | 16,928 | `LOSS` |
| Backend down 3 s | 2,000 | 0 | 0 | 0 | 0 | `COMPLETE` |
| Backend down 25 s | 8,000 | 3,205 | 3,205 | 3,205 | 3,205 | `LOSS` |
| Backend answers 200 but loses 1 request in 7 | 10,000 | 1,024 | 1,024 | 1,024 | 1,024 | `LOSS` |
| Loss and duplicates together | 6,000 | 512 | -1,904 | 512 | 512 | `LOSS` |
| End of the stream lost | 4,000 | 1,440 | 1,440 | 0 | 1,440 | `LOSS` |
| Process killed (`kill -9`) | 2,574 | 30 | 30 | 0 | 0 | `UNPROVEN` |
| One source of two never connects | 1,000 | 500 | 500 | 0 | 0 | `COMPLETE` + `ABSENT` |

How to read it:

- **Row count** gives a negative loss when duplicates exceed losses: the 512 lost logs are invisible.
- **End of the stream lost**: numbers alone find 0, checkpoints find all of them.
- **`kill -9`**: logs emitted after the last checkpoint cannot be counted. The verdict is
  `UNPROVEN`, not `COMPLETE`. A shorter `checkpoint_interval` narrows that window.
- **A source that never connects** can only be found with an inventory (`--expect`).

The lab ran three times with the same verdicts. Loss counts in the outage and kill scenarios vary
with timing. The backend is a test double: these figures do not describe a real SIEM or the Collector.

Cost, from [`lab/bench.txt`](lab/bench.txt): about 2 µs per log, and 97 bytes per record in
uncompressed OTLP, plus one checkpoint per interval.

## Use

```python
resource = Resource.create({"service.name": "dc01"})
provider = LoggerProvider(resource=resource)
provider.add_log_record_processor(
    SequenceLogRecordProcessor(
        BatchLogRecordProcessor(OTLPLogExporter()),
        resource,
        checkpoint_interval=60,
        # its own path, so a full log queue cannot take the checkpoint down with it
        checkpoint_processor=SimpleLogRecordProcessor(OTLPLogExporter()),
    )
)
```

```sh
pip install .
otel-log-verify stored.jsonl --expect dc01,dc02
```

The input is OTLP JSON, one request per line, as written by the Collector `file` exporter.
Exit code: 0 complete, 1 loss or absent source, 2 unreadable input, 3 unproven.

### Splunk

Same rules in SPL. **Not run yet**: check the field names your OTLP ingestion produces, and use a
time range that covers the whole life of the streams.

```spl
index=my_index "audit.sequence.stream_id"=*
| rename "audit.sequence.*" as seq_*, "service.name" as source_name
| stats dc(seq_number) as received max(seq_number) as max_seen max(seq_last_number) as announced
        max(eval(if(seq_end=="true",1,0))) as closed by source_name seq_stream_id
| eval expected=max(coalesce(max_seen,0), coalesce(announced,0)), missing=expected-received
| eval verdict=case(missing>0,"LOSS", closed==1,"COMPLETE", true(),"UNPROVEN")
```

## Test

```sh
pip install -e ".[test]"
python -m pytest
python lab/run.py                      # 10 scenarios, about 90 seconds
PYTHONPATH=src python lab/bench.py
```

## Limits

See "Boundaries" in [SPEC.md](SPEC.md). The main ones: no protection against a malicious
emitter, nothing is known about events lost before the SDK, and sources that cannot run an SDK
(Windows, syslog, files) need a Collector processor, which does not exist yet.

## License

Apache-2.0
