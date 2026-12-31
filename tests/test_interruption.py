"""在回环 TLS 上限制录制存储，核验实时连续、离线断档和独立起点。"""
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from live_fixture import Exchange, Feed, frame
from test_record import run
from test_seek import seek


class Continuous(Feed):
    count = 21
    oversize_at = None

    def snapshot(self, symbol):
        self.send_json({"lastUpdateId": 100, "bids": [["100", "1"]], "asks": [["101", "1"]]})

    def stream(self, symbol):
        for n in range(self.count):
            last = 101 + n
            payload = json.dumps(dict(e="depthUpdate", s=symbol, E=n * 30000, U=last if n else 98,
                                      u=last, b=[["100", str(n + 1)]], a=[]))
            if n == self.oversize_at:
                payload += " " * 32768
            self.wfile.write(frame(payload.encode()))
            time.sleep(.05)
        self.rfile.read(1)


def collect(root, *args):
    with Exchange(root, Continuous) as exchange:
        data = run("live", root / "capture", *exchange.options, "--mock-fast", "--duration-ms", "1250", *args)
    return data, root / "capture" / data[0]["batch"] / "BTCUSDT"


for failure in ("low_space", "disk_full", "sync_failed"):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        history = root / "capture" / "prior" / "BTCUSDT"
        history.mkdir(parents=True)
        old = history / "1.bin"
        old.write_bytes(b"old recording")
        week_ago = time.time() - 8 * 86400
        os.utime(old, (week_ago, week_ago))
        data, path = collect(root, "--mock-outage", failure, "9", "13")
        assert old.read_bytes() == b"old recording"
        alerts = [v for v in data if v["recording"] == "interrupted"]
        assert alerts and all(v["valid"] and v["avg_spread_60s"] == 20 for v in alerts), alerts
        assert alerts[0]["recording_error"] == failure and alerts[0]["recording_gap_first"] == 9, alerts[0]
        assert alerts[-1]["L"] > alerts[0]["L"]
        assert data[-2]["valid"] and data[-2]["recording"] == "recording"
        history = run("replay", path)
        resumed = next(v for v in history if "recording_gap_first" in v)
        end = resumed["record"] - 1
        assert resumed["recording_gap_first"] == 9 and resumed["recording_gap_last"] == end >= 12
        assert resumed["recording_gap_reason"] == failure
        assert resumed["valid"] and resumed["warming"] and resumed["avg_spread_60s"] is None
        assert resumed["type"] == "delta" and resumed["L"] == data[end]["L"]
        assert [v["record"] for v in history] == [v["record"] for v in data if not 9 <= v["record"] <= end]
        for view in history:
            original = data[view["record"] - 1]
            for key in ("symbol", "batch", "L", "version", "valid", "bids", "asks"):
                assert original[key] == view[key], (key, original, view)
        gap = seek(path, data[10]["receive_ms"])
        assert gap["reason"] == "recording_gap" and not gap["valid"] and gap["unknown"] == [9, end], gap
        assert gap["recording_gap_reason"] == failure
        assert seek(path, data[7]["receive_ms"])["record"] == 8
        restored = seek(path, resumed["receive_ms"])
        assert restored["warming"] and restored["L"] == resumed["L"]
        assert seek(path, data[-2]["receive_ms"])["avg_spread_60s"] == 20
        report, = run("inspect", path)
        assert report["recording_gaps"] == [[9, end]] and report["verified"] == data[-1]["record"], report
        assert report["recording_gap_reasons"] == [failure]
        output = root / "export.csv"
        run("export", output, "replay", path, "BTCUSDT")
        with output.open() as stream:
            rows = list(csv.DictReader(stream))
        assert [int(v["source_record"]) for v in rows] == [v["record"] for v in history]
        assert rows[8]["recording_gap_reason"] == failure
        assert rows[8]["recording_gap_first"] == "9" and int(rows[8]["recording_gap_last"]) == end
        # 恢复后的下一条可能是补深快照，故障只注入后续第一条增量。
        target = next(v for v in history if v["record"] > end + 1 and v["type"] == "delta")
        event_rows = run("fault", path, "BTCUSDT", "duplicate", str(target["record"]))
        assert any(v.get("action") == "duplicate" and v["source_record"] == target["record"] for v in event_rows)
        resumed_event = next(v for v in event_rows if v.get("source_record") == end + 1)
        for key in ("normal", "fault"):
            assert resumed_event[key]["valid"] and resumed_event[key]["L"] == resumed["L"]
            assert resumed_event[key]["recording_gap_first"] == 9
            assert resumed_event[key]["recording_gap_reason"] == failure
        assert event_rows[-1]["first_difference"] is None
        if failure == "low_space":
            anchor, = path.glob("*.start")
            anchor.write_bytes(b"incomplete")
            assert "resume checkpoint CRC32C mismatch" in run("replay", path, fail=True)


class Burst(Continuous):
    def stream(self, symbol):
        for n in range(90):
            last = 101 + n
            payload = json.dumps(dict(e="depthUpdate", s=symbol, E=n * 1000, U=last if n else 98,
                                      u=last, b=[["100", str(n+1)]], a=[]))
            self.wfile.write(frame(payload.encode()))
            if n < 6 or n > 79:
                time.sleep(.06)
        self.rfile.read(1)


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    with Exchange(root, Burst) as exchange:
        data = run("live", root / "capture", *exchange.options, "--mock-fast",
                   "--mock-disk-limit", "4", "--mock-disk-ms", "10", "--duration-ms", "1450")
    assert any(v["valid"] and v["recording_error"] == "disk_queue_full" for v in data)
    assert data[-2]["recording"] == "recording" and data[-2]["disk_peak"] <= 4
    assert data[-2]["recording_missing"] > 0 and data[-2]["L"] == 190
    path = root / "capture" / data[0]["batch"] / "BTCUSDT"
    replayed = run("replay", path)
    assert len(replayed) + data[-2]["recording_missing"] == data[-1]["record"], ([row["record"] for row in replayed], data[-2])
    assert replayed[-2]["L"] == 190


class Limited(Continuous):
    count = 27


# 只限制采集子进程的单文件大小，实际触发写入失败，不改变主机余量。
def limited_capture(root, handler, limit, duration):
    with Exchange(root, handler) as exchange:
        launch = """import os, sys, resource, signal
signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
limit = int(sys.argv.pop(1))
resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
os.execv(sys.argv[1], sys.argv[1:])
"""
        result = subprocess.run([sys.executable, "-c", launch, str(limit), sys.argv[1], "live", root / "capture",
                                 *exchange.options, "--mock-fast", "--duration-ms", str(duration)],
                                text=True, capture_output=True, timeout=8)
        assert result.returncode == 0 and "recording interrupted" in result.stderr, result.stderr
        return list(map(json.loads, result.stdout.splitlines()))


with tempfile.TemporaryDirectory() as tmp:
    data = limited_capture(Path(tmp), Limited, 512, 1750)
    assert any(v["valid"] and v["recording"] == "interrupted" and v["L"] >= 124 for v in data)
    assert all(v["verified"] == 0 for v in data)


class PartialWrite(Continuous):
    count = 53
    # 先完成至少一次刷盘，再让一条合法增量超过单文件限制。后续小分段可以重新写入。
    oversize_at = 31


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = limited_capture(root, PartialWrite, 16384, 3100)
    path = root / "capture" / data[0]["batch"] / "BTCUSDT"
    prefix = next(v["verified"] for v in data if v["verified"] > 0)
    interrupted = next(v for v in data if v["recording"] == "interrupted")
    assert prefix >= 10 and interrupted["verified"] >= prefix, (prefix, interrupted["verified"])
    assert data[-2]["recording"] == "recording"
    report, = run("inspect", path)
    (first, last), = report["recording_gaps"]
    assert first == interrupted["verified"] + 1 and last >= first, report
    history = run("replay", path)
    assert [v["record"] for v in history] == [v["record"] for v in data if not first <= v["record"] <= last]
    for view in history[:first - 1]:
        original = data[view["record"] - 1]
        assert all(view[key] == original[key] for key in ("receive_ms", "L", "valid", "bids", "asks"))
    assert seek(path, data[9]["receive_ms"])["L"] == data[9]["L"]
    assert seek(path, data[first - 1]["receive_ms"])["unknown"] == [first, last]
    assert seek(path, data[last]["receive_ms"])["record"] == last + 1


# 最后一次刷盘失败且不再有后续增量时，停机仍应尽力封存已确认前缀。
class FinalFlush(Continuous):
    count = 30


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = limited_capture(root, FinalFlush, 5000, 1850)
    path = root / "capture" / data[0]["batch"] / "BTCUSDT"
    report, = run("inspect", path)
    assert report["status"] == "partial" and report["replayable"], report
    assert report["verified"] == max(v["verified"] for v in data) >= 10
    assert len(run("replay", path)) == report["verified"]
    assert seek(path, data[9]["receive_ms"])["record"] == 10
    assert seek(path, data[report["verified"]]["receive_ms"])["reason"] == "unknown_tail"
