"""devices knows where each device is. It registers itself in Consul with its own address, so that others find it."""

import json
import os
import socket
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = 8080
ROOMS = {"d-1": "kitchen", "d-2": "garage"}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"status": "up"})
        device = self.path.removeprefix("/devices/")
        if device in ROOMS:
            return self.reply(200, {"id": device, "room": ROOMS[device]})
        self.reply(404, {"error": "no such device"})

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def register():
    address = socket.gethostbyname(socket.gethostname())
    body = {"Name": "devices", "ID": "devices-1", "Address": address, "Port": PORT,
            "Check": {"HTTP": f"http://{address}:{PORT}/health", "Interval": "2s"}}
    request = urllib.request.Request(os.environ["CONSUL_URL"] + "/v1/agent/service/register",
                                     json.dumps(body).encode(), method="PUT")
    urllib.request.urlopen(request, timeout=10).close()


if __name__ == "__main__":
    server = ThreadingHTTPServer(("", PORT), Handler)
    register()
    server.serve_forever()
