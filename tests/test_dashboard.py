"""从回环 HTTP 接口验收完整视图、质量状态与 SSE 重连。"""
from contextlib import contextmanager
from http.client import HTTPConnection
import json
from pathlib import Path
import socket
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'examples'))
from demo import Exchange, SyntheticFeed
from tempfile import TemporaryDirectory


@contextmanager
def dashboard(root, *options, handler=SyntheticFeed):
    with socket.socket() as available:
        available.bind(('127.0.0.1', 0))
        port = available.getsockname()[1]
    with Exchange(root, handler) as exchange:
        command = [sys.argv[1], "live", root / "capture", *exchange.options, "--all", "--mock-fast",
                   "--web", str(port), *options]
        with subprocess.Popen(command, stdout=subprocess.DEVNULL) as proc:
            try:
                end = time.monotonic() + 8
                while time.monotonic() < end and proc.poll() is None:
                    try:
                        if request(port, "/health")['alive']:
                            break
                    except ConnectionRefusedError:
                        time.sleep(.02)
                else:
                    raise AssertionError("dashboard did not start")
                yield port
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=8)


def http(port, path, method='GET', body=None, headers=None):
    connection = HTTPConnection("127.0.0.1", port, timeout=4)
    connection.request(method, path, body, headers or {})
    return connection.getresponse()


def request(port, path, status=200, **options):
    with http(port, path, **options) as response:
        content = response.read()
        assert response.status == status, (response.status, content)
        return json.loads(content)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, dashboard(Path(tmp)) as port:
        first = request(port, "/api/live")
        assert first["alive"] and first["mode"] == "live" and first["task_id"]
        assert {v['symbol'] for v in first["symbols"]} == {'BTCUSDT', 'ETHUSDT', 'SOLUSDT'}
        assert all("raw" not in v and v["source"] == "mock" for v in first["symbols"])
        assert request(port, "/metrics")["revision"] >= first["revision"]
        request(port, "/health", 403, headers={"Host": "example.com"})
        request(port, "/api/live", 404, method="POST")
        request(port, "/1.bin", 404)

        with http(port, "/events") as slow, http(port, "/events") as events:
            assert slow.status == events.status == 200
            assert events.getheader("Content-Type").startswith("text/event-stream")
            previous = first["revision"]
            for _ in range(15):
                line = events.readline()
                assert line.startswith(b'data: '), line
                frame = json.loads(line[6:])
                assert events.readline() == b'\n'
                assert frame["task_id"] == first["task_id"] and frame["revision"] > previous
                previous = frame["revision"]
                if all(v["valid"] and v["rate"] > 0 for v in frame["symbols"]):
                    break
            else:
                raise AssertionError(frame)
            for view in frame["symbols"]:
                assert len(view["bids"]) == len(view["asks"]) == 10
                assert view["ask_cumulative"][1] == sum(row[1] for row in view["asks"][:2])
                assert view["bid_cumulative"][-1] == sum(row[1] for row in view["bids"])
                assert view["queue_us"] >= 0 and view["last_sync_ms"] >= 0 and "last_recovery" in view
                assert view["warming"] and not view["feature_ready"] and view["recording"] == "recording"
            assert frame["rss_bytes"] > 0 and frame["free_bytes"] > 0
        assert request(port, "/api/live")["revision"] > previous
        with http(port, "/") as page:
            assert page.status == 200 and "utf-8" in page.getheader("Content-Type")
            content = page.read().decode()
            assert "TickReplay" in content and "十档盘口" in content
            assert "排队 (μs)" in content and "最近同步 (ms)" in content

    with TemporaryDirectory() as tmp, dashboard(Path(tmp), "--mock-outage", "disk_full", "7", "20") as port:
        first_outage = resumed = None
        advanced = False
        for _ in range(90):
            current = request(port, "/api/live")["symbols"][0]
            if current["recording"] == "interrupted" and current["valid"]:
                if first_outage is None:
                    first_outage = current
                if current["record"] > first_outage["record"] and current["L"] > first_outage["L"]:
                    advanced = True
            # 写盘可能在同一条行情上恢复，单独等待恢复后的下一条有效增量。
            elif first_outage and current["recording"] == "recording" and current["valid"]:
                if resumed is None:
                    resumed = current
                if current["L"] > resumed["L"]:
                    break
            time.sleep(.05)
        assert first_outage and advanced and resumed, (first_outage, advanced, resumed)
        assert current["record"] > resumed["record"] > first_outage["record"] and current["valid"]
        assert current["L"] > resumed["L"]
        assert current["recording"] == "recording" and current["recording_missing"] > 0
