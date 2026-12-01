import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

IS_READY = True
NODE_ID = "node-unknown"
PORT = 8081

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

    def log_message(self, format, *args):
        print(f"[{NODE_ID}:{PORT}] {args[0]}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    NODE_ID = args.node_id
    PORT = args.port

    server = ThreadingHTTPServer(("127.0.0.1", PORT), MockSearchHandler)
    print(f"Iniciando {NODE_ID} en http://127.0.0.1:{PORT} (Ready={IS_READY})")
    server.serve_forever()