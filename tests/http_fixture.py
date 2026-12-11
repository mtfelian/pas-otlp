"""Verify a native test executable with a local OTLP HTTP receiver."""

import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Receiver(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    accepted = []
    requests = []

    def log_message(self, *_):
        pass

    def do_POST(self):
        length = int(self.headers["Content-Length"])
        raw = self.rfile.read(length)
        document = json.loads(raw)
        resource = document["resourceSpans"][0]
        scope = resource["scopeSpans"][0]
        self.requests.append((self.path, self.headers["Content-Type"], length, raw))
        if self.path.startswith("/retry/") and len(self.requests) == 1:
            status, body = 503, b"{}"
        elif self.path.startswith("/partial/"):
            status, body = 200, b'{"partialSuccess":{"rejectedSpans":"1"}}'
        elif self.path.startswith("/invalid/"):
            status, body = 400, b"{}"
        else:
            status, body = 200, b"{}"
            self.accepted.append((resource["resource"]["attributes"], scope["spans"]))
        self.send_response(status)
        if status == 503:
            self.send_header("Retry-After", "0")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def run(executable):
    env = {
        **os.environ,
        "OTEL_RESOURCE_ATTRIBUTES": "service.name=example,scope.value=one%2Ctwo%3Dthree",
        "OTEL_EXPORTER_OTLP_INSECURE": "false",
    }
    with ThreadingHTTPServer(("127.0.0.1", 0), Receiver) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{server.server_port}"
            for case in ("retry", "partial", "invalid"):
                Receiver.requests.clear()
                Receiver.accepted.clear()
                subprocess.run([executable, f"{base_url}/{case}/"], env=env, check=True, timeout=15)
                expected_batches = 4 if case == "retry" else 3
                assert len(Receiver.requests) == expected_batches, (case, len(Receiver.requests))
                for path, content_type, length, _ in Receiver.requests:
                    assert path == f"/{case}/v1/traces"
                    assert content_type == "application/json"
                    assert length <= 512 * 1024
                if case != "retry":
                    continue
                assert Receiver.requests[0][3] == Receiver.requests[1][3]
                spans = []
                for attributes, batch in Receiver.accepted:
                    resource = {item["key"]: item["value"]["stringValue"] for item in attributes}
                    assert resource == {"service.name": "example", "scope.value": "one,two=three"}
                    assert 0 < len(batch) <= 128
                    spans.extend(batch)
                assert len(spans) == 257
                by_name = {s["name"]: s for s in spans}
                server_span = by_name["GET /sample"]
                client_span = by_name["outbound"]
                consumer = by_name["consume sample"]
                assert server_span["kind"] == 2 and client_span["kind"] == 3
                assert client_span["traceId"] == server_span["traceId"]
                assert client_span["parentSpanId"] == server_span["spanId"]
                assert client_span["status"]["code"] == 1
                assert server_span["parentSpanId"] == "8899aabbccddeeff"
                assert consumer["links"][0]["traceId"] == server_span["traceId"]
                assert consumer["traceId"] != server_span["traceId"]
                assert all(int(s["endTimeUnixNano"]) >= int(s["startTimeUnixNano"]) for s in spans)
        finally:
            server.shutdown()
            thread.join()
    print("OTLP HTTP fixture passed")


if __name__ == "__main__":
    run(sys.argv[1])
