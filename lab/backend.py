# SPDX-License-Identifier: Apache-2.0
"""OTLP/HTTP logs backend with fault injection. Stores what it keeps as OTLP JSON lines.

Faults (sent to POST /fault as JSON), applied to requests that carry application logs:
  {"mode": "ok"}
  {"mode": "slow", "seconds": 0.2}
  {"mode": "unavailable"}              answers 503, stores nothing
  {"mode": "ack_and_lose", "every": 7} answers 200, stores nothing for 1 request in N
  {"mode": "store_and_fail", "every": 5} stores, then answers 503 for 1 request in N (the client resends)
Checkpoints travel through the same server and suffer "slow" and "unavailable" too.
"""

import gzip
import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from google.protobuf.json_format import MessageToJson
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest

CHECKPOINT = "audit.sequence.checkpoint"
fault, lock, counter = {"mode": "ok"}, threading.Lock(), {"log_requests": 0}
out = open(sys.argv[2], "w", encoding="utf-8")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def answer(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        global fault
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/fault":
            with lock:
                fault = json.loads(body)
                counter["log_requests"] = 0
            return self.answer(200)
        if self.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
        request = ExportLogsServiceRequest.FromString(body)
        has_logs = any(
            r.event_name != CHECKPOINT
            for rl in request.resource_logs for sl in rl.scope_logs for r in sl.log_records
        )
        with lock:
            current = dict(fault)
            if has_logs:
                counter["log_requests"] += 1
            hit = has_logs and counter["log_requests"] % current.get("every", 1) == 0
        mode = current["mode"]
        if mode == "slow":
            time.sleep(current["seconds"])
        if mode == "unavailable":
            return self.answer(503)
        if mode == "ack_and_lose" and hit:
            return self.answer(200)
        with lock:
            out.write(MessageToJson(request, indent=None) + "\n")
            out.flush()
        self.answer(503 if mode == "store_and_fail" and hit else 200)


ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
