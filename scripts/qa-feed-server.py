#!/usr/bin/env python3
"""Fifty deterministic local-only HTTPS RSS feeds for an isolated integration test."""
import argparse
import hashlib
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import ssl
from xml.sax.saxutils import escape

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--catalog", action="store_true", help="print source JSON instead of starting the server")
    ap.add_argument("--port", type=int, default=18443)
    ap.add_argument("--cert", type=Path)
    ap.add_argument("--key", type=Path)
    ap.add_argument("--version-file", type=Path, default=Path("local/fixture-version.txt"))
    ap.add_argument("--round", type=int, default=1, help="change on a new test run to get fresh article IDs")
    cfg = ap.parse_args()
    if not 1024 <= cfg.port <= 65535 or cfg.round < 1:
        ap.error("invalid unprivileged port or run number")
    ids = ["loopback-feed"] + ["fixture%02d" % i for i in range(1, 50)]
    paths = {"/feed/" + source: source for source in ids}
    if cfg.catalog:
        print(json.dumps([dict(id=s, url="https://127.0.0.1:%d%s" % (cfg.port, p))
                          for p,s in paths.items()], indent=2))
        return
    if not cfg.cert or not cfg.key:
        ap.error("--cert and --key are required to serve local HTTPS")
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in paths:
                self.send_error(404); return
            try:
                rev = cfg.version_file.read_text(encoding="utf-8").strip()
            except OSError:
                self.send_error(503); return
            if not rev.isascii() or not rev.isdigit() or len(rev) > 12:
                self.send_error(503); return
            src = paths[self.path]
            key = "%d-%s" % (cfg.round, src)
            etag = '"' + hashlib.sha256((key + "-" + rev).encode()).hexdigest() + '"'
            if self.headers.get("If-None-Match") == etag:
                self.send_response(304); self.send_header("ETag", etag); self.end_headers(); return
            title = "云端验收 RSS 文章 " + src
            payload = ('<rss version="2.0"><channel><title>QA</title><item><guid isPermaLink="false">'
                       + key + '</guid><title>' + escape(title) + '</title><link>https://news.example.test/'
                       + key + '</link><description>QA revision ' + rev
                       + '</description></item></channel></rss>').encode("utf-8")
            self.send_response(200); self.send_header("ETag", etag)
            self.send_header("Content-Type", "application/rss+xml; charset=UTF-8")
            self.send_header("Content-Length", str(len(payload))); self.end_headers(); self.wfile.write(payload)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(str(cfg.cert), str(cfg.key))
    with ThreadingHTTPServer(("127.0.0.1", cfg.port), Handler) as server:
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        server.serve_forever()
if __name__ == "__main__":
    main()
