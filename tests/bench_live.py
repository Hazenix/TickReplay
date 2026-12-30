"""用固定一组模拟消息测量三段时延。只连回环 TLS，用独立进程运行每个场景。"""
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
from queue import Queue
import select
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from live_fixture import Exchange, Feed, frame
from test_dashboard import http
from test_reference import synthetic


class Fixed(Feed):
    def snapshot(self, symbol):
        self.send_json(self.server.snapshot)

    def stream(self, symbol):
        try:
            while body := self.server.frames.get(timeout=15):
                self.wfile.write(body)
        except OSError:
            pass


def summarize(values):
    values.sort()
    n = len(values)
    if not n:
        return {"n": 0, "p50_us": None, "p99_us": None}
    assert values[0] >= 0
    return {"n": n, "p50_us": values[(n-1)//2], "p99_us": values[(99*n-1)//100]}


def high_water(pid):
    # Linux 上 wait4 的 ru_maxrss 可能包含启动器在 exec 前的峰值。
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except ProcessLookupError:
        pass
    return None


def wait_usage(app, *, stop=False):
    peak = None
    if stop:
        if sys.platform == "linux":
            peak = high_water(app.pid)
        app.terminate()
    elif sys.platform == "linux":
        # 观察内核累计高水位。pidfd 在子进程结束时立即唤醒，短任务读不到时保留空值。
        fd = os.pidfd_open(app.pid)
        try:
            while not select.select([fd], [], [], .05)[0]:
                peak = high_water(app.pid) or peak
        finally:
            os.close(fd)
    _, status, usage = os.wait4(app.pid, 0)
    app.returncode = os.waitstatus_to_exitcode(status)
    assert app.returncode == 0, app.returncode
    if sys.platform != "linux":
        peak = usage.ru_maxrss // (1024 if sys.platform == "darwin" else 1)
    return dict(cpu_s=round(usage.ru_utime + usage.ru_stime, 5), rss_kib=peak,
                rss_source="VmHWM" if sys.platform == "linux" else "ru_maxrss")


def measure(binary, rate, duration, disk, board, output=None):
    assert 0 < rate*duration < 32760
    frames = []
    snapshot = None
    updates = 0
    for i, event in enumerate(synthetic(rate * duration)):
        if i == 1:
            snapshot = event
            continue
        if i > 1 and event["u"] == last:
            continue
        last = event["u"]
        if i > 1:
            updates += len(event["b"]) + len(event["a"])
        frames.append(frame(json.dumps(event, separators=(",", ":")).encode()))
    first, *payload = frames
    assert len(payload) == rate * duration
    signature = hashlib.sha256(first + json.dumps(snapshot).encode() + b"".join(payload)).hexdigest()
    with TemporaryDirectory() as temp, ExitStack() as session:
        root = Path(temp)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        exchange = session.enter_context(Exchange(root, Fixed))
        exchange.snapshot = snapshot
        exchange.frames = Queue()
        exchange.frames.put(first)
        cmd = [binary, "live", root / "capture", *exchange.options, "--mock-measure",
               "disk" if disk else "memory", "--duration-ms", str(10000 + duration * 1000)]
        if board:
            cmd += ["--web", str(port)]
        with (root / "log").open("w") as log, subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=log) as app:
            try:
                deadline = time.monotonic() + 5
                while '"book_ready"' not in (root / "log").read_text():
                    if app.poll() is not None or time.monotonic() > deadline:
                        raise AssertionError((root / "log").read_text()[:500])
                    time.sleep(.01)
                if board:
                    client = session.enter_context(http(port, "/events"))
                    assert client.status == 200 and client.readline().startswith(b"data: ")
                start_ms = time.time_ns() // 1_000_000
                start = time.monotonic()
                for j in range(100*duration):
                    chunk = b"".join(payload[j*rate//100:(j+1)*rate//100])
                    if chunk:
                        exchange.frames.put(chunk)
                    time.sleep(max(0, start + (j + 1)*.01 - time.monotonic()))
                elapsed = time.monotonic() - start
                time.sleep(.2)
                usage = wait_usage(app, stop=True)
            finally:
                if app.poll() is None:
                    app.terminate()
                exchange.frames.put(None)
        events = list(map(json.loads, (root / "log").read_text().splitlines()))
        result, = [e for e in events if e["event"] == "mock_measure"]
        samples = result["samples"]
        if output:
            with output.open("x") as file:
                json.dump(result, file)
        assert not result["truncated"]
        assert len(samples) == rate * duration, (len(samples), rate * duration)
        assert not result["market_drops"] and not result["disk_drops"]
        invalid = sum(e["event"] == "book_invalid" and e["reason"] != "stopped" for e in events)
        assert not invalid
        assert not any(e["event"] in ("recording interrupted", "reconnect") for e in events)
        assert all(d >= c >= m for m,c,_,d in samples if d)
        assert all((verified > 0) == disk for _,_,_,verified in samples)
        assert any(view for _,_,view,_ in samples) == board
        files = sum(f.stat().st_size for f in (root / "capture").rglob("*") if f.is_file())
        assert (files > 0) == disk
        return dict(rate=rate, start_ms=start_ms, elapsed_s=round(elapsed, 5), sha256=signature,
                    batches_per_s=round(len(samples)/elapsed, 2), updates_per_s=round(updates/elapsed, 2),
                    updates=updates, batches=len(samples), disk=disk, board=board,
                    commit=summarize([c-m for m,c,_,_ in samples]),
                    render=summarize([v-c for _,c,v,_ in samples if v]),
                    persist=summarize([d-m for m,_,_,d in samples if d]),
                    market_peak=result["market_peak"], disk_peak=result["disk_peak"], invalid=invalid,
                    bytes=files, **usage)
