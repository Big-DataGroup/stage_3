import argparse
import json
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

IS_READY = True
NODE_ID = "node-unknown"
PORT = 8081
CONSUL_URL = "http://127.0.0.1:8500"


class MockSearchHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        global IS_READY
        parsed = urlparse(self.path)

        if parsed.path == "/internal/health/ready":
            if IS_READY:
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"READY")
            else:
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"NOT_READY")

        elif parsed.path == "/internal/toggle-ready":
            IS_READY = not IS_READY
            state = "READY (200)" if IS_READY else "NOT_READY (503)"
            print(f"[{NODE_ID}] Estado cambiado manualmente a: {state}")
            self.send_response(200)
            self.end_headers()
            self.wfile.write(state.encode())

        elif parsed.path == "/internal/search":
            if not IS_READY:
                self.send_response(503)
                self.end_headers()
                self.wfile.write(b"Node not ready to serve index")
                return

            query = parse_qs(parsed.query).get("q", [""])[0]
            payload = {
                "query": query,
                "served_by": NODE_ID,
                "port": PORT,
                "results": ["doc_1", "doc_2"]
            }
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("X-Backend-Node", f"{NODE_ID}:{PORT}")
            self.end_headers()
            self.wfile.write(body)

        else:
            self.send_response(404)
            self.end_headers()

    def do_HEAD(self):
        parsed = urlparse(self.path)
        if parsed.path in ("/internal/health/ready", "/internal/search"):
            self.send_response(200 if IS_READY else 503)
            self.send_header("X-Backend-Node", f"{NODE_ID}:{PORT}")
            self.end_headers()
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        print(f"[{NODE_ID}:{PORT}] {args[0]}")


def register_in_consul(node_id: str, port: int) -> None:
    payload = {
        "ID": node_id,
        "Name": "search-service",
        "Tags": ["design-b", "worker"],
        "Address": "127.0.0.1",
        "Port": port,
        "Check": {
            "CheckID": f"{node_id}-readiness",
            "Name": f"{node_id} Readiness Check",
            "HTTP": f"http://127.0.0.1:{port}/internal/health/ready",
            "Interval": "2s",
            "Timeout": "1s",
            "DeregisterCriticalServiceAfter": "30s"
        }
    }
    req = urllib.request.Request(
        f"{CONSUL_URL}/v1/agent/service/register",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="PUT"
    )
    try:
        with urllib.request.urlopen(req) as resp:
            print(f"[{node_id}] Registrado en Consul (HTTP {resp.status})")
    except urllib.error.HTTPError as e:
        print(f"[ERROR Consul {e.code}] {e.read().decode('utf-8', errors='replace')}")
        raise


def deregister_from_consul(node_id: str) -> None:
    try:
        req = urllib.request.Request(
            f"{CONSUL_URL}/v1/agent/service/deregister/{node_id}",
            method="PUT"
        )
        with urllib.request.urlopen(req) as resp:
            print(f"[{node_id}] Dado de baja en Consul (HTTP {resp.status})")
    except Exception:
        pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    NODE_ID = args.node_id
    PORT = args.port

    server = ThreadingHTTPServer(("127.0.0.1", PORT), MockSearchHandler)
    print(f"Iniciando {NODE_ID} en http://127.0.0.1:{PORT} (Ready={IS_READY})")
    register_in_consul(NODE_ID, PORT)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(f"\nDeteniendo {NODE_ID}...")
        deregister_from_consul(NODE_ID)
        server.server_close()