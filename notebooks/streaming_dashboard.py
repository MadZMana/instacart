"""Serve the live Instacart streaming dashboard from the WSL host."""

import argparse
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit


class DashboardHandler(BaseHTTPRequestHandler):
    def __init__(self, *args, output, **kwargs):
        self.output = output
        super().__init__(*args, **kwargs)

    def do_GET(self):
        route = urlsplit(self.path).path
        if route == "/":
            body = Path(__file__).with_suffix(".html").read_bytes()
            self.respond(200, "text/html; charset=utf-8", body)
        elif route == "/api/metrics":
            files = list(self.output.glob("*/dashboard.json"))
            latest = max(files, key=lambda file: file.parent.name, default=None)
            body = latest.read_bytes() if latest else b"null"
            self.respond(200, "application/json; charset=utf-8", body)
        else:
            self.respond(404, "text/plain; charset=utf-8", b"Halaman tidak ditemukan.")

    def respond(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        if not self.path.startswith("/api/metrics"):
            super().log_message(format, *args)


def main():
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8501)
    parser.add_argument("--output", type=Path, default=root / "output/streaming")
    args = parser.parse_args()
    handler = partial(DashboardHandler, output=args.output)
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler) as server:
        print(f"Dashboard: http://localhost:{args.port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
