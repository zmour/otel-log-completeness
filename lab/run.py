# SPDX-License-Identifier: Apache-2.0
"""Runs every failure scenario and compares the verifier with the ground truth."""

import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

LAB = Path(__file__).parent
WORK = LAB / "work"
sys.path.insert(0, str(LAB.parent / "src"))
from otel_log_completeness.names import CHECKPOINT_EVENT  # noqa: E402
from otel_log_completeness.verify import build_report  # noqa: E402

ENV = {**os.environ, "PYTHONPATH": str(LAB.parent / "src")}


def stored_event_ids(path):
    ids = []
    for line in path.read_text(encoding="utf-8").splitlines():
        for rl in json.loads(line)["resourceLogs"]:
            for sl in rl["scopeLogs"]:
                for record in sl["logRecords"]:
                    ids += [a["value"]["stringValue"] for a in record["attributes"] if a["key"] == "event.id"]
    return ids


def gaps_only_missing(path):
    """What sequence numbers alone would find, without any checkpoint."""
    lines = [x for x in path.read_text(encoding="utf-8").splitlines() if CHECKPOINT_EVENT not in x]
    return sum(s["missing"] for s in build_report(lines)["streams"])


class Lab:
    def __init__(self, name):
        self.name, self.dir, self.apps, self.sources = name, WORK / name, [], []
        self.dir.mkdir(parents=True, exist_ok=True)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.store = self.dir / "stored.jsonl"
        self.backend = subprocess.Popen([sys.executable, LAB / "backend.py", str(self.port), self.store], env=ENV)
        for _ in range(100):
            try:
                self.fault(mode="ok")
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("backend did not start")

    def fault(self, **spec):
        url = f"http://127.0.0.1:{self.port}/fault"
        urllib.request.urlopen(urllib.request.Request(url, json.dumps(spec).encode()), timeout=5).close()

    def app(self, count, rate=0, source="dc01", port=None):
        ledger = self.dir / f"ledger-{source}"
        self.sources.append(source)
        log = open(self.dir / f"app-{source}.log", "w")
        args = ["--endpoint", f"http://127.0.0.1:{port or self.port}/v1/logs", "--ledger", ledger]
        args += ["--count", count, "--rate", rate, "--source", source]
        self.apps.append(subprocess.Popen([sys.executable, LAB / "app.py", *map(str, args)], env=ENV, stderr=log))
        return self.apps[-1]

    def finish(self, inventory=()):
        for app in self.apps:
            app.wait(timeout=180)
        self.backend.kill()
        self.backend.wait()
        emitted = {x for s in self.sources for x in (self.dir / f"ledger-{s}").read_text().split()}
        ids = stored_event_ids(self.store)
        report = build_report(self.store.read_text(encoding="utf-8").splitlines(), inventory)
        (self.dir / "report.json").write_text(json.dumps(report, indent=2))
        verdicts = [s["verdict"] for s in report["streams"]] + ["ABSENT"] * len(report["absent_sources"])
        return {
            "scenario": self.name,
            "emitted": len(emitted),
            "stored_rows": len(ids),
            "truly_lost": len(emitted - set(ids)),
            "row_count_says_lost": len(emitted) - len(ids),
            "verifier_missing": sum(s["missing"] for s in report["streams"]),
            "gaps_only_missing": gaps_only_missing(self.store),
            "duplicates": sum(s["duplicates"] for s in report["streams"]),
            "verdicts": verdicts,
        }


def clean(lab):
    lab.app(2000, 1000)


def backend_stores_duplicates(lab):
    lab.fault(mode="store_and_fail", every=3)
    lab.app(3000, 1000)


def burst_overflows_sdk_queue(lab):
    lab.fault(mode="slow", seconds=0.2)
    lab.app(20000)


def short_outage(lab):
    lab.app(2000, 200)
    time.sleep(3)
    lab.fault(mode="unavailable")
    time.sleep(3)
    lab.fault(mode="ok")


def long_outage(lab):
    lab.app(8000, 200)
    time.sleep(5)
    lab.fault(mode="unavailable")
    time.sleep(25)
    lab.fault(mode="ok")


def backend_acknowledges_but_loses(lab):
    lab.fault(mode="ack_and_lose", every=7)
    lab.app(10000, 2000)


def loss_hidden_by_duplicates(lab):
    app = lab.app(6000, 1000)
    time.sleep(2)
    lab.fault(mode="ack_and_lose", every=2)
    time.sleep(1.5)
    lab.fault(mode="store_and_fail", every=2)
    app.wait()


def end_of_stream_lost(lab):
    app = lab.app(4000, 1000)
    time.sleep(3)
    lab.fault(mode="ack_and_lose", every=1)
    app.wait()


def killed_process(lab):
    app = lab.app(10**6, 500)
    time.sleep(5.3)
    app.send_signal(signal.SIGKILL)


def source_never_connected(lab):
    lab.app(500, 1000)
    with socket.socket() as s:  # a port nobody listens on
        s.bind(("127.0.0.1", 0))
        lab.app(500, 1000, source="dc02", port=s.getsockname()[1])
        for app in lab.apps:
            app.wait()


SCENARIOS = [
    clean, backend_stores_duplicates, burst_overflows_sdk_queue, short_outage, long_outage,
    backend_acknowledges_but_loses, loss_hidden_by_duplicates, end_of_stream_lost, killed_process,
    source_never_connected,
]


def honest(row):
    """The success criterion of SPEC.md: the exact loss, or openly not proven."""
    exact = row["verifier_missing"] == row["truly_lost"]
    return exact or not {"UNPROVEN", "ABSENT"}.isdisjoint(row["verdicts"])


def main():
    wanted = sys.argv[1:]
    rows = []
    for scenario in SCENARIOS:
        if wanted and scenario.__name__ not in wanted:
            continue
        lab = Lab(scenario.__name__)
        try:
            scenario(lab)
            row = lab.finish(inventory=lab.sources)
        finally:
            lab.backend.kill()
            for app in lab.apps:
                app.kill()
        row["pass"] = honest(row)
        rows.append(row)
        print(json.dumps(row), flush=True)
    if not wanted:
        (LAB / "results.json").write_text(json.dumps(rows, indent=2) + "\n")
    return 0 if all(r["pass"] for r in rows) else 1


if __name__ == "__main__":
    sys.exit(main())
