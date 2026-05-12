#!/usr/bin/env python3
from __future__ import annotations

import hashlib
import hmac
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


HOST = "127.0.0.1"
PORT = 8799
WEBHOOK_SECRET = "replace-me"


def verify_signature(secret: str, timestamp: str, raw_body: str, signature: str) -> bool:
    expected = hmac.new(
        secret.encode("utf-8"),
        f"{timestamp}.{raw_body}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return hmac.compare_digest(f"sha256={expected}", signature)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802
        content_length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(content_length).decode("utf-8")
        timestamp = self.headers.get("X-LagZero-Timestamp", "")
        signature = self.headers.get("X-LagZero-Signature", "")
        valid = verify_signature(WEBHOOK_SECRET, timestamp, raw_body, signature)
        payload = json.loads(raw_body)

        print("event_id:", payload.get("event_id"))
        print("event_type:", payload.get("event_type"))
        print("incident_id:", payload.get("incident", {}).get("incident_id"))
        print("signature_valid:", valid)
        print(json.dumps(payload, indent=2, sort_keys=True))

        body = json.dumps({"ok": True, "signature_valid": valid}).encode("utf-8")
        self.send_response(HTTPStatus.ACCEPTED)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        return


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Listening on http://{HOST}:{PORT}")
    server.serve_forever()


if __name__ == "__main__":
    main()
