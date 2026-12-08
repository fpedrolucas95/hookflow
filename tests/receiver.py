from http.server import BaseHTTPRequestHandler, HTTPServer
class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get('Content-Length',0)))
        print('Received delivery', self.headers.get('Idempotency-Key'), flush=True)
        self.send_response(204);self.end_headers()
HTTPServer(('127.0.0.1',9090),Handler).serve_forever()
