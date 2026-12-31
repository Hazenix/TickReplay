"""本机回环验收独占写锁、启动核查与有界停止。"""
from live_fixture import Feed, Exchange, frame, delta
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


class FeedOnce(Feed):
    def stream(self, symbol):
        self.wfile.write(frame(delta(symbol)))
        self.rfile.read(1)

    def snapshot(self, symbol):
        self.send_json({"lastUpdateId": 100, "bids": [["100.05", "1"]], "asks": [["101", "1"]]})


with tempfile.TemporaryDirectory() as name, Exchange(Path(name), FeedOnce) as exchange:
    capture = Path(name) / "capture"
    exe = sys.argv[1]
    command = [exe, "live", capture, *exchange.options]
    with subprocess.Popen([*command, "--duration-ms", "5000"], stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True) as live:
        try:
            first = json.loads(live.stdout.readline())
            second = subprocess.run([*command, "--duration-ms", "250"], text=True,
                                    capture_output=True, timeout=3)
            assert second.returncode and "recording root already locked" in second.stderr, second
            assert exchange.paths.count("/ws/btcusdt@depth@100ms") == 1
        finally:
            live.terminate()
            output, log = live.communicate(timeout=5)
    assert live.returncode == 0, log
    history = capture / first["batch"] / "BTCUSDT"
    report = json.loads(subprocess.check_output([exe, "inspect", history]))
    assert report["status"] == "complete" and report["verified"] > 1, report
    events = list(map(json.loads, log.splitlines()))
    assert events[0]["event"] == "preflight" and events[0]["free_bytes"] > 0, events
    assert events[-1]["event"] == "shutdown" and events[-1]["verified"] == report["verified"]
    assert events[-1]["received"] == report["verified"] and events[-1]["symbol"] == "BTCUSDT"
    final = json.loads(output.splitlines()[-1])
    assert not final["connected"] and not final["valid"] and not final["feature_ready"]
    assert first["connected"] and first["persist_lag_ms"] is None and first["last_recovery"] is None
    assert first["recording"] == "recording" and not first["valid"]

    # 模拟进程退出时最后一条停在半帧，旧分段必须原样保留。
    old = history / "1.bin"
    broken = old.read_bytes()[:-2]
    old.write_bytes(broken)
    restarted = subprocess.run([*command, "--duration-ms", "1200"], text=True, capture_output=True,
                               timeout=5, check=True)
    assert old.read_bytes() == broken
    startup = list(map(json.loads, restarted.stderr.splitlines()))
    previous = next(entry for entry in startup if entry["event"] == "previous_tail")
    assert previous["status"] == "damaged" and previous["batch"] == first["batch"], previous
    assert previous["first_bad"] == report["verified"] and previous["verified"] == report["verified"] - 1
    views = list(map(json.loads, restarted.stdout.splitlines()))
    assert views[0]["batch"] != first["batch"] and views[0]["L"] == 0 and not views[0]["valid"]
    assert any(v["valid"] and v["L"] == 101 and v["warming"] for v in views)
    assert views[-1]["persist_lag_ms"] is not None
    assert startup[-1]["verified"] == views[-1]["record"]

    # 重建旧索引会更新目录 mtime。不同位数的批次按数值选取，时钟回拨后仍须另开新批。
    archive = Path(name) / "archive"
    older = archive / "999999999999999999" / "BTCUSDT"
    newer = archive / "4000000000000000000" / "BTCUSDT"
    rows = (Path(__file__).resolve().parents[1] / "examples/seven.tsv").read_bytes()
    for directory in (older, newer):
        subprocess.run([exe, "record", directory], input=rows, stdout=subprocess.DEVNULL, check=True)
    last_segment = newer / "1.bin"
    last_segment.write_bytes(last_segment.read_bytes()[:-2])
    os.utime(newer, (1, 1))
    subprocess.run([exe, "reindex", older], check=True)
    assert older.stat().st_mtime > newer.stat().st_mtime
    resumed = subprocess.run([exe, "live", archive, *exchange.options, "--duration-ms", "650"],
                             text=True, capture_output=True, timeout=4, check=True)
    previous = next(item for item in map(json.loads, resumed.stderr.splitlines()) if item["event"] == "previous_tail")
    assert previous["batch"] == newer.parent.name and previous["status"] == "damaged", previous
    assert previous["first_bad"] == 7
    assert int(json.loads(resumed.stdout.splitlines()[0])["batch"]) > int(newer.parent.name)

    # 日志消费者挂起或退出时，实时盘口和正常封存仍要推进。
    for blocked_pipe in (True, False):
        read_fd, write_fd = os.pipe()
        try:
            if blocked_pipe:
                os.set_blocking(write_fd, False)
                for size in (4096, 1):
                    try:
                        while True:
                            os.write(write_fd, b"x" * size)
                    except BlockingIOError:
                        pass
                os.set_blocking(write_fd, True)
            else:
                os.close(read_fd)
            quiet = subprocess.run([*command, "--duration-ms", "650"], stdout=subprocess.PIPE,
                                   stderr=write_fd, timeout=4, check=True)
        finally:
            os.close(write_fd)
            if blocked_pipe:
                os.close(read_fd)
        views = list(map(json.loads, quiet.stdout.splitlines()))
        assert any(view["valid"] for view in views) and not views[-1]["connected"]
        recorded = capture / views[-1]["batch"] / "BTCUSDT"
        status = json.loads(subprocess.check_output([exe, "inspect", recorded]))
        assert status["status"] == "complete" and status["verified"] == views[-1]["record"], status

    invalid = Path(name) / "regular_file"
    invalid.write_text("original")
    blocked = subprocess.run([exe, "live", invalid, *exchange.options], text=True, capture_output=True, timeout=3)
    assert blocked.returncode and invalid.read_text() == "original"

    refused = subprocess.run([*command, "--mock-dns-error", "--duration-ms", "200"],
                             text=True, capture_output=True, timeout=3)
    retries = [entry for entry in map(json.loads, refused.stderr.splitlines()) if "retry_ms" in entry]
    assert refused.returncode and 1000 <= retries[0]["retry_ms"] <= 1200 and "DNS" in retries[0]["reason"]
    assert retries[0]["symbol"] == "BTCUSDT" and retries[0]["record"] == 1

    class Blocked(FeedOnce):
        def metadata(self, symbol):
            self.send_json({}, code=451)

    with Exchange(Path(name), Blocked) as denied:
        stopped = subprocess.run([exe, "live", capture, *denied.options, "--duration-ms", "1000"],
                                 text=True, capture_output=True, timeout=3)
        assert stopped.returncode == 77 and "HTTP 451" in stopped.stderr
        assert all("retry_ms" not in item for item in map(json.loads, stopped.stderr.splitlines()))

# 未配置或配置值错误时，服务入口不会尝试连接公开市场。
launcher = Path(__file__).resolve().parents[1] / 'deploy' / 'tickreplay-start'
for mode in ('disabled', 'unknown', 'mock'):
    preflight = subprocess.run(['/bin/sh', launcher], env={'TICKREPLAY_MODE': mode},
                               capture_output=True, text=True, timeout=2)
    assert preflight.returncode == 78 and json.loads(preflight.stderr)['event'] == 'preflight_failed', preflight

with tempfile.TemporaryDirectory() as name:
    unavailable = subprocess.run(['/bin/sh', launcher], env={'TICKREPLAY_MODE': 'mock',
                                 'TICKREPLAY_DATASETS': str(Path(name) / 'missing.json')},
                                 capture_output=True, text=True, timeout=2)
    assert unavailable.returncode == 78 and json.loads(unavailable.stderr)['reason'] == 'unreadable dataset registry'
