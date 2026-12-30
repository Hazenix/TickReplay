"""积压中的实时视图须立即撤销，封存回放按实际接收顺序保留失效边界。"""
import json
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event
import time

from live_fixture import Exchange, Feed, frame
from test_dashboard import request
from test_depth_refresh import depth, snapshot
from test_record import run


class Backlog(Feed):
    def do_GET(self):
        # 先让观察者见到断线，再允许第二次握手。不能用固定延时猜测重连时机。
        if self.path.startswith("/ws/") and self.path in self.server.paths:
            self.server.reconnect.wait(2)
        super().do_GET()

    def stream(self, symbol):
        if self.server.paths.count(self.path) == 1:
            self.wfile.write(frame(json.dumps(depth(101, first=98)).encode()))
            if self.server.burst.wait(2):
                updates = [frame(json.dumps(depth(n)).encode()) for n in range(102, 126)]
                self.wfile.write(b"".join(updates) + frame(b"\x03\xe8", 8))
        else:
            self.wfile.write(frame(json.dumps(depth(201, first=198)).encode()))
            self.rfile.read(1)

    def snapshot(self, symbol):
        self.send_json(snapshot(100 if self.server.paths.count(self.path) == 1 else 200, 12))


def wait_view(port, predicate):
    deadline = time.monotonic() + 3
    latest = None
    while time.monotonic() < deadline:
        try:
            latest, = request(port, "/health")["symbols"]
            if predicate(latest):
                return latest
        except ConnectionRefusedError:
            pass
        time.sleep(.005)
    raise AssertionError(latest)


def assert_revoked(view):
    assert not view["valid"] and not view["bids"] and not view["asks"], view
    assert not view["feature_ready"] and view["spread"] is None and view["mid_price"] is None
    assert view["bid_coverage"] == view["ask_coverage"] == "missing", view


if __name__ == "__main__":
    with TemporaryDirectory() as temp:
        root = Path(temp)
        with socket.socket() as available:
            available.bind(("127.0.0.1", 0))
            port = available.getsockname()[1]
        with Exchange(root, Backlog) as exchange, (root / "terminal").open("x") as output:
            exchange.burst, exchange.reconnect = Event(), Event()
            command = [sys.argv[1], "live", root / "capture", *exchange.options, "--mock-fast",
                       "--web", str(port), "--mock-market-ms", "20", "--duration-ms", "5000"]
            with subprocess.Popen(command, stdout=output) as process:
                try:
                    first = wait_view(port, lambda v: v["valid"])
                    assert first["L"] == 101 and first["bid_coverage"] == "full"
                    exchange.burst.set()
                    closed = wait_view(port, lambda v: not v["connected"])
                    assert closed["market_queue"] > 1 and closed["record"] < closed["received"]
                    assert_revoked(closed)
                    exchange.reconnect.set()
                    # 握手成功也不意味着新簿就绪。旧队列中的报价仍不能重新发布。
                    reconnected = wait_view(port, lambda v: v["connected"])
                    assert reconnected["active_connection"] == 1 and reconnected["market_queue"] > 1
                    assert_revoked(reconnected)
                    recovered = wait_view(port, lambda v: v["valid"])
                    assert recovered["active_connection"] == 2 and recovered["L"] == 201
                finally:
                    exchange.reconnect.set()
                    process.terminate()
                    process.wait(timeout=5)
                assert process.returncode == 0

        live = list(map(json.loads, (root / "terminal").read_text().splitlines()))
        stored = run("replay", root / "capture" / first["batch"] / "BTCUSDT")
        assert len(live) == len(stored)
        for key in ("record", "type", "L", "version", "connection", "sync_round"):
            assert [v[key] for v in live] == [v[key] for v in stored], key
        lost = next(v for v in stored if v["type"] == "disconnect")
        assert lost["record"] == closed["received"] and lost["L"] == 125 and not lost["valid"]
        assert all(v["valid"] for v in stored[first["record"] - 1:lost["record"] - 1])
        pending = live[closed["record"]:lost["record"] - 1]
        assert pending
        for view in pending:
            assert_revoked(view)
        assert not any(v["valid"] for v in live[lost["record"] - 1:recovered["record"] - 1])
