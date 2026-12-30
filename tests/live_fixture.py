"""只在本地回环上模拟 Binance Spot 的 WSS 与 HTTPS，无第三方依赖。"""
import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import ssl
import struct
import subprocess
import threading


def certificate(root, name="localhost"):
    cert, key = root / "localhost.pem", root / "localhost.key"
    config = root / "openssl.cnf"
    config.write_text(f"""[req]
distinguished_name=dn
x509_extensions=ext
prompt=no
[dn]
CN={name}
[ext]
subjectAltName=DNS:{name}
""")
    subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
                    "-keyout", key, "-out", cert, "-config", config], check=True, capture_output=True)
    return cert, key


def frame(payload, opcode=1):
    size = len(payload)
    length = bytes([size]) if size < 126 else b'\x7e' + struct.pack('>H', size)
    return bytes([opcode | 128]) + length + payload


def delta(symbol, start=98, end=101):
    return json.dumps({"e": "depthUpdate", "s": symbol, "E": 100, "U": start, "u": end,
                       "b": [["100.05", "0.007"]], "a": []}).encode()


class Feed(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.paths.append(self.path)
        if self.path.startswith('/ws/'):
            symbol = self.path[4:].split('@')[0].upper()
            key = self.headers['Sec-WebSocket-Key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
            self.send_response_only(101, 'Switching Protocols')
            self.send_header('Upgrade', 'websocket')
            self.send_header('Connection', 'Upgrade')
            self.send_header('Sec-WebSocket-Accept', base64.b64encode(hashlib.sha1(key.encode()).digest()).decode())
            self.end_headers()
            self.close_connection = True
            self.stream(symbol)
        elif self.path.startswith('/api/v3/exchangeInfo?symbol='):
            self.metadata(self.path.split('=')[1])
        elif self.path.startswith('/api/v3/depth?symbol='):
            self.snapshot(self.path.split('=')[1].split('&')[0])
        else:
            self.send_error(404)

    def send_json(self, body, code=200, retry=None):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header('Content-Length', str(len(data)))
        if retry is not None:
            self.send_header('Retry-After', str(retry))
        self.end_headers()
        self.wfile.write(data)

    def stream(self, symbol):
        payload = delta(symbol)
        self.wfile.write(b'\x01\x05' + payload[:5] + frame(b'pong-test', 9) + frame(payload[5:], 0))
        self.connection.settimeout(10)
        if self.rfile.read(2) != b'\x8a\x89':
            return
        mask = self.rfile.read(4)
        self.server.pong = bytes(c ^ mask[i % 4] for i, c in enumerate(self.rfile.read(9)))
        self.rfile.read(1)

    def metadata(self, symbol):
        self.send_json({"symbols": [{"symbol": symbol, "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.05"},
            {"filterType": "LOT_SIZE", "stepSize": "0.001"}]}]})

    def snapshot(self, symbol):
        self.send_json({"lastUpdateId": 97 if self.server.paths.count(self.path) == 1 else 100,
                        "bids": [["100.05", "0.012"], ["99", "0.004"]], "asks": [["101", "0.008"]]})


class Exchange(ThreadingHTTPServer):
    def __init__(self, root, handler=Feed, name="localhost"):
        super().__init__(('127.0.0.1', 0), handler)
        self.cert, key = certificate(root, name)
        self.paths, self.pong = [], None
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, key)
        self.socket = context.wrap_socket(self.socket, server_side=True)
        self.options = ['--mock', str(self.server_port), self.cert]
        threading.Thread(target=self.serve_forever, args=(0.05,), daemon=True).start()

    def __exit__(self, *args):
        self.shutdown()
        super().__exit__(*args)
