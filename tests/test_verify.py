# SPDX-License-Identifier: Apache-2.0
import json

from otel_log_completeness.names import CHECKPOINT_EVENT, END, LAST_NUMBER, NUMBER, STREAM_ID
from otel_log_completeness.verify import build_report, exit_code, main


def line(*records, source="dc01", stream="s1"):
    def attribute(key, value):
        kind = "boolValue" if isinstance(value, bool) else "intValue" if isinstance(value, int) else "stringValue"
        return {"key": key, "value": {kind: str(value) if kind == "intValue" else value}}

    out = []
    for record in records:
        attributes = {STREAM_ID: stream, **record}
        item = {"attributes": [attribute(k, v) for k, v in attributes.items()]}
        if LAST_NUMBER in record:
            item["eventName"] = CHECKPOINT_EVENT
        out.append(item)
    resource = {"attributes": [attribute("service.name", source)]}
    return json.dumps({"resourceLogs": [{"resource": resource, "scopeLogs": [{"logRecords": out}]}]})


def n(*numbers):
    return [{NUMBER: i} for i in numbers]


def stream_of(*lines):
    return build_report(lines)["streams"][0]


def test_gap_in_the_middle():
    s = stream_of(line(*n(1, 2, 5), {LAST_NUMBER: 5, END: True}))
    assert (s["verdict"], s["missing"], s["missing_ranges"]) == ("LOSS", 2, [(3, 4)])


def test_truncated_tail_is_seen_only_thanks_to_the_checkpoint():
    assert stream_of(line(*n(1, 2)))["verdict"] == "UNPROVEN"
    s = stream_of(line(*n(1, 2), {LAST_NUMBER: 4}))
    assert (s["verdict"], s["missing_ranges"]) == ("LOSS", [(3, 4)])


def test_duplicates_do_not_hide_a_loss():
    s = stream_of(line(*n(1, 2, 2), {LAST_NUMBER: 3, END: True}))
    assert (s["verdict"], s["missing"], s["duplicates"]) == ("LOSS", 1, 1)


def test_order_and_batches_do_not_matter():
    assert stream_of(line({LAST_NUMBER: 3, END: True}), line(*n(3)), line(*n(1, 2)))["verdict"] == "COMPLETE"


def test_everything_lost_but_the_checkpoint():
    assert stream_of(line({LAST_NUMBER: 7}))["missing_ranges"] == [(1, 7)]


def test_absent_source_needs_the_inventory():
    data = [line(*n(1), {LAST_NUMBER: 1, END: True})]
    assert exit_code(build_report(data)) == 0
    report = build_report(data, ["dc01", "dc02"])
    assert report["absent_sources"] == ["dc02"] and exit_code(report) == 1


def test_records_without_number_are_counted_not_ignored():
    assert build_report([line({"user": "ali"}), line(*n(0))])["unnumbered_records"] == 2


def test_empty_input_is_not_a_success():
    assert exit_code(build_report([])) == 3


def test_cli_exit_codes(tmp_path, capsys):
    good, bad = tmp_path / "good", tmp_path / "bad"
    good.write_text(line(*n(1), {LAST_NUMBER: 1, END: True}))
    bad.write_text('{"resourceLogs": [')
    assert main([str(good)]) == 0 and "COMPLETE" in capsys.readouterr().out
    assert main([str(bad)]) == 2
    bad.write_text("[1]")
    assert main([str(bad)]) == 2
    assert main([str(tmp_path / "none")]) == 2
