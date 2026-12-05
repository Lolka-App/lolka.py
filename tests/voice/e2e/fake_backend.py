"""Фейковый backend проверки токена голосового сервера: токен `u<id>` -> user <id>, комната `stand`."""

import json
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _reply(self, obj):
        data = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode() or "{}"
        if "token/validate" in self.path:
            m = re.fullmatch(r"u(\d+)", json.loads(body).get("token", ""))
            self._reply({"valid": True, "user_id": int(m.group(1)), "room_id": "stand"} if m else {"valid": False})
        else:
            self._reply({})

    do_GET = do_POST


class Server(ThreadingHTTPServer):
    request_queue_size = 512  # 100 ботов подключаются разом: backlog по умолчанию (5) даёт «fetch failed»
    daemon_threads = True


if __name__ == "__main__":
    Server(("0.0.0.0", int(sys.argv[1]) if len(sys.argv) > 1 else 9999), Handler).serve_forever()
