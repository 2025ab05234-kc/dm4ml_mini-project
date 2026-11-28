"""Mock TorqueWorks maintenance API (standard library only, runs on Windows and Linux).

    python pipeline.py api            # serve in the foreground on http://127.0.0.1:8765

Endpoints
    GET /health
    GET /tickets?updated_since=<ISO-8601 UTC>&page=<n>&page_size=<1..200>
        -> {"api_version": 1, "page": 1, "page_size": 200, "total": 873,
            "next_page": 2 | null, "data": [ {ticket}, ... ]}
        Tickets are ordered by (updated_at, ticket_id). `updated_since` is exclusive.

Like a real vendor API it is a little unfriendly: page_size is capped at 200, and
roughly one request in 25 fails with HTTP 503 (retry it).
"""
from __future__ import annotations

import json
import random
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

DEFAULT_PORT = 8765


def _handler(payload_path: Path, flaky: bool):
    rnd = random.Random(42)

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):  # keep the console quiet
            pass

        def _send(self, code: int, body: dict):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            url = urlparse(self.path)
            if url.path == "/health":
                return self._send(200, {"status": "ok"})
            if url.path != "/tickets":
                return self._send(404, {"error": "not found"})
            if flaky and rnd.random() < 0.04:
                return self._send(503, {"error": "service temporarily unavailable, retry"})
            q = parse_qs(url.query)
            try:
                page = max(1, int(q.get("page", ["1"])[0]))
                size = min(200, max(1, int(q.get("page_size", ["100"])[0])))
            except ValueError:
                return self._send(400, {"error": "page and page_size must be integers"})
            since = q.get("updated_since", [""])[0]
            doc = json.loads(payload_path.read_text())
            rows = sorted(doc["tickets"], key=lambda r: (r["updated_at"], r["ticket_id"]))
            if since:
                since = since.replace("+00:00", "Z")
                rows = [r for r in rows if r["updated_at"] > since]
            chunk = rows[(page - 1) * size: page * size]
            nxt = page + 1 if page * size < len(rows) else None
            return self._send(200, {"api_version": doc["api_version"], "page": page, "page_size": size,
                                    "total": len(rows), "next_page": nxt, "data": chunk})
    return H


def make_server(root: Path, port: int = DEFAULT_PORT, flaky: bool = True) -> ThreadingHTTPServer:
    payload = root / "data" / "sources" / "api" / "tickets.json"
    if not payload.exists():
        raise SystemExit("No API data found. Run `python pipeline.py generate` first.")
    return ThreadingHTTPServer(("127.0.0.1", port), _handler(payload, flaky))


def serve_forever(root: Path, port: int = DEFAULT_PORT):
    srv = make_server(root, port)
    print(f"Mock maintenance API on http://127.0.0.1:{port}  (Ctrl+C to stop)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


def serve_in_background(root: Path, port: int = DEFAULT_PORT) -> ThreadingHTTPServer:
    """Start the API on a daemon thread; call .shutdown() when done. Handy inside ingest code."""
    srv = make_server(root, port)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv
