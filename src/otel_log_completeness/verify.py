# SPDX-License-Identifier: Apache-2.0
"""Reads stored OTLP JSON logs and says, per stream, what is missing.

Input: one ExportLogsServiceRequest per line, the format of the Collector file exporter.
Exit code: 0 all complete, 1 loss or absent source, 2 unreadable input, 3 unproven.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field

from .names import CHECKPOINT_EVENT, END, LAST_NUMBER, NUMBER, STREAM_ID


@dataclass
class Stream:
    source: str = ""
    numbers: set[int] = field(default_factory=set)
    records: int = 0
    announced: int = 0
    closed: bool = False

    @property
    def expected(self) -> int:
        return max(self.announced, max(self.numbers, default=0))

    @property
    def missing(self) -> int:
        return self.expected - len(self.numbers)

    @property
    def verdict(self) -> str:
        if self.missing:
            return "LOSS"
        return "COMPLETE" if self.closed else "UNPROVEN"

    def missing_ranges(self) -> list[tuple[int, int]]:
        ranges, previous = [], 0
        for number in [*sorted(self.numbers), self.expected + 1]:
            if number > previous + 1:
                ranges.append((previous + 1, number - 1))
            previous = number
        return ranges


def _attributes(items: list[dict]) -> dict:
    out = {}
    for item in items:
        value = item.get("value", {})
        if "intValue" in value:  # OTLP JSON encodes int64 as a string
            out[item["key"]] = int(value["intValue"])
        else:
            out[item["key"]] = next(iter(value.values()), None)
    return out


def read_streams(lines, source_attribute: str = "service.name") -> tuple[dict[str, Stream], int]:
    """Returns the streams by id, and how many records carried no sequence number."""
    streams: dict[str, Stream] = {}
    unnumbered = 0
    for line in lines:
        if not line.strip():
            continue
        for resource_logs in json.loads(line).get("resourceLogs", []):
            resource = _attributes(resource_logs.get("resource", {}).get("attributes", []))
            for scope_logs in resource_logs.get("scopeLogs", []):
                for record in scope_logs.get("logRecords", []):
                    attributes = _attributes(record.get("attributes", []))
                    stream_id = attributes.get(STREAM_ID)
                    is_checkpoint = record.get("eventName") == CHECKPOINT_EVENT
                    number = attributes.get(LAST_NUMBER if is_checkpoint else NUMBER)
                    valid = isinstance(number, int) and number >= (0 if is_checkpoint else 1)
                    if not stream_id or not valid:
                        unnumbered += 1
                        continue
                    stream = streams.setdefault(stream_id, Stream())
                    stream.source = str(resource.get(source_attribute, ""))
                    if is_checkpoint:
                        stream.announced = max(stream.announced, number)
                        stream.closed |= attributes.get(END) is True
                    else:
                        stream.records += 1
                        stream.numbers.add(number)
    return streams, unnumbered


def build_report(lines, expected_sources=(), source_attribute: str = "service.name") -> dict:
    streams, unnumbered = read_streams(lines, source_attribute)
    seen = {s.source for s in streams.values()}
    return {
        "streams": [
            {
                "source": s.source,
                "stream_id": stream_id,
                "verdict": s.verdict,
                "expected": s.expected,
                "received": len(s.numbers),
                "missing": s.missing,
                "duplicates": s.records - len(s.numbers),
                "closed": s.closed,
                "missing_ranges": s.missing_ranges(),
            }
            for stream_id, s in sorted(streams.items(), key=lambda kv: (kv[1].source, kv[0]))
        ],
        "absent_sources": sorted(set(expected_sources) - seen),
        "unnumbered_records": unnumbered,
    }


def exit_code(report: dict) -> int:
    verdicts = {s["verdict"] for s in report["streams"]}
    if "LOSS" in verdicts or report["absent_sources"]:
        return 1
    return 0 if verdicts == {"COMPLETE"} else 3


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="otel-log-verify", description=__doc__.splitlines()[0])
    parser.add_argument("file", help="OTLP JSON lines")
    parser.add_argument("--expect", default="", help="comma-separated sources that must be present")
    parser.add_argument("--source-attribute", default="service.name")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    try:
        with open(args.file, encoding="utf-8") as handle:
            report = build_report(handle, filter(None, args.expect.split(",")), args.source_attribute)
    except (OSError, ValueError, AttributeError, KeyError, TypeError) as error:
        print(f"cannot read {args.file}: {error}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(report, indent=2))
        return exit_code(report)
    for s in report["streams"]:
        print(
            f"{s['verdict']:<9} source={s['source']} expected={s['expected']} received={s['received']} "
            f"missing={s['missing']} duplicates={s['duplicates']} stream={s['stream_id'][:8]}"
        )
        for first, last in s["missing_ranges"][:10]:
            print(f"          missing {first}-{last}")
        if len(s["missing_ranges"]) > 10:
            print(f"          ... {len(s['missing_ranges']) - 10} more ranges, use --json")
    for source in report["absent_sources"]:
        print(f"ABSENT    source={source}")
    if report["unnumbered_records"]:
        print(f"note: {report['unnumbered_records']} records carry no sequence number (attribute limit reached, or another emitter)")
    return exit_code(report)


if __name__ == "__main__":
    sys.exit(main())
