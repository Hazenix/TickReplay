"""使用本机 TLS 控制元数据到达时刻，核对未同步原文与不同标的的独立状态。"""
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event

from live_fixture import Exchange, Feed, delta


class Pending(Feed):
    def metadata(self, symbol):
        self.server.requested.set()
        self.rfile.read(1)


exe = sys.argv[1]
with TemporaryDirectory() as folder:
    root = Path(folder)
    with Exchange(root, Pending) as source:
        source.requested = Event()
        with subprocess.Popen([exe, "live", root / "capture", *source.options, "--duration-ms", "5000"],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
            assert source.requested.wait(3)
            process.terminate()
            output, logs = process.communicate(timeout=4)
            assert process.returncode == 0 and not output, (output, logs)
    shutdown = next(row for row in map(json.loads, logs.splitlines()) if row["event"] == "shutdown")
    history = root / "capture" / shutdown["batch"] / "BTCUSDT"
    assert shutdown["received"] >= 2 and shutdown["verified"] == 0 and shutdown["needs_check"]
    assert (history / "1.bin").is_file(), (shutdown, list(history.glob("*")))
    assert delta("BTCUSDT") in (history / "1.bin").read_bytes()
    report = json.loads(subprocess.check_output([exe, "inspect", history]))
    assert report["reason"] == "metadata_pending" and report["durable"] == shutdown["received"], report
    assert not report["replayable"] and report["verified"] == 0 and not (history / "1.json").exists()
    rejected = subprocess.run([exe, "replay", history], capture_output=True)
    assert rejected.returncode and not rejected.stdout


class InvalidFirst(Feed):
    def metadata(self, symbol):
        if symbol == "BTCUSDT" and self.server.paths.count(self.path) == 1:
            self.send_json({"symbols": []})
        else:
            super().metadata(symbol)

    def snapshot(self, symbol):
        self.send_json({"lastUpdateId": 100, "bids": [["100", "0.004"]], "asks": [["101", "0.008"]]})


with TemporaryDirectory() as folder:
    root = Path(folder)
    with Exchange(root, InvalidFirst) as source:
        result = subprocess.run([exe, "live", root / "capture", *source.options, "--all", "--mock-fast",
                                 "--duration-ms", "650"], capture_output=True, text=True, timeout=6)
        assert result.returncode == 0, result.stderr
        assert source.paths.count("/api/v3/exchangeInfo?symbol=BTCUSDT") == 2
        assert all(source.paths.count(f"/ws/{symbol}usdt@depth@100ms") == 1 for symbol in ("btc", "sol", "eth")), source.paths
    logs = list(map(json.loads, result.stderr.splitlines()))
    assert any(row.get("reason") == "exchangeInfo symbol mismatch" and row["symbol"] == "BTCUSDT" for row in logs)
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        final, = [row for row in logs if row["event"] == "shutdown" and row["symbol"] == symbol]
        folder = root / "capture" / final["batch"] / symbol
        rows = list(map(json.loads, subprocess.check_output([exe, "replay", folder]).splitlines()))
        assert len(rows) == final["received"] == final["verified"]
        assert any(row["valid"] and row["L"] == 101 for row in rows)
        assert all(row["type"] != "disconnect" for row in rows[:-1])
        if symbol == "BTCUSDT":
            assert any(row["type"] == "control" and json.loads(row["raw"]) == {"symbols": []}
                       for row in rows if row["raw"].startswith("{"))


class BlockedUntilReady(InvalidFirst):
    def metadata(self, symbol):
        if symbol == "BTCUSDT" and not self.server.release.is_set():
            self.send_json({"symbols": []})
        else:
            Feed.metadata(self, symbol)


# BTC 多次返回空列表时另外两路已处理并持久化。恢复精度后原始字节也只能出现一次。
with TemporaryDirectory() as folder:
    import time
    root = Path(folder)
    with Exchange(root, BlockedUntilReady) as source:
        source.release = Event()
        with subprocess.Popen([exe, "live", root / "capture", *source.options, "--all", "--duration-ms", "6500"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True) as process:
            try:
                deadline = time.monotonic() + 4
                while time.monotonic() < deadline:
                    assert process.poll() is None
                    progress = {file.parent.name: json.loads(file.read_text())
                                for file in (root / "capture").glob("*/*/1.progress")}
                    if all(progress.get(symbol, {}).get("verified", 0) >= 4 for symbol in ("SOLUSDT", "ETHUSDT")) \
                       and "BTCUSDT" in progress:
                        break
                    time.sleep(.025)
                else:
                    raise AssertionError(progress)
                btc = progress["BTCUSDT"]
                assert btc["status"] == "metadata_pending" and btc["durable"] >= 2 and not btc["verified"]
                history = root / "capture" / btc["batch"] / "BTCUSDT"
                assert not (history / "1.json").exists()
                source.release.set()
                while time.monotonic() < deadline + 2:
                    if json.loads((history / "1.progress").read_text())["verified"] >= 4:
                        break
                    time.sleep(.025)
                else:
                    raise AssertionError("BTC did not recover after metadata became available")
            finally:
                process.terminate()
                _, logs = process.communicate(timeout=4)
            assert process.returncode == 0, logs
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        rows = list(map(json.loads, subprocess.check_output([exe, "replay", history.parent / symbol]).splitlines()))
        assert [row["raw"] for row in rows if row["type"] == "delta"] == [delta(symbol).decode()]
        assert any(row["valid"] and row["L"] == 101 and row["bids"][0] == [2001, 7] for row in rows)
