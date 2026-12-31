"""Linux 回环负载复测。运行 python3 tests/isolation_load.py build/tickreplay。"""
from contextlib import contextmanager
import json
import os
from pathlib import Path
from queue import Queue
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from live_fixture import Exchange, Feed, frame
from test_dashboard import request


symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]


def payload(symbol, number):
    position = 100 + number
    return (f'{{"e":"depthUpdate","s":"{symbol}","E":{100 * number},"U":{98 if number == 1 else position},'
            f'"u":{position},"b":[["100","{number}"]],"a":[] }}')


class Load(Feed):
    def snapshot(self, symbol):
        self.send_json(dict(lastUpdateId=100, bids=[[str(p), "7"] for p in range(100, 90, -1)],
                            asks=[[str(p), "3"] for p in range(101, 111)]))

    def stream(self, symbol):
        channel = self.server.inputs[symbol]
        try:
            self.wfile.write(frame(payload(symbol, 1).encode()))
            while chunk := channel.get():
                self.wfile.write(chunk)
        except OSError:
            pass


def wait(port, condition):
    end = time.monotonic() + 9
    current = {}
    while time.monotonic() < end:
        try:
            current = request(port, "/health")
            if all(lane["valid"] and condition(lane) for lane in current["symbols"]):
                return current
        except ConnectionRefusedError:
            pass
        time.sleep(.02)
    raise AssertionError(current)


@contextmanager
def capture(root, *options, trace=subprocess.DEVNULL):
    with socket.socket() as available:
        available.bind(("127.0.0.1", 0))
        port = available.getsockname()[1]
    with Exchange(root, Load) as feed:
        feed.inputs = {symbol: Queue() for symbol in symbols}
        command = [sys.argv[1], "live", root / "capture", *feed.options, "--web", str(port), "--all", *options]
        with subprocess.Popen(command, stdout=trace) as proc:
            try:
                wait(port, lambda lane: lane["L"] == 101)
                yield port, feed.inputs, proc.pid
            finally:
                proc.terminate()
                try:
                    # 先等采集进程退出，避免模拟端抢先关闭 TLS 令正常停机变成断网。
                    assert proc.wait(timeout=10) == 0
                finally:
                    for channel in feed.inputs.values():
                        channel.put(None)


def verify(root, symbol, expected, live=None):
    batch, = (root / "capture").iterdir()
    raw = subprocess.check_output([sys.argv[1], "replay", batch / symbol])
    history = list(map(json.loads, raw.splitlines()))
    if live is not None:
        assert len(history) == len(live)
        for original, replay in zip(live, history):
            for key in ("record", "L", "valid", "bids", "asks"):
                assert original[key] == replay[key], (replay["record"], key)
    changes = [v for v in history if v["type"] == "delta"]
    assert len(changes) == expected, (symbol, len(changes), expected)
    for number, row in enumerate(changes, 1):
        assert row["raw"] == payload(symbol, number), (symbol, number)
        if number == 1:
            assert not row["valid"]
            row, = [item for item in history if item["type"] == "snapshot"]
        assert row["valid"] and row["L"] == number + 100 and row["gap_count"] == 0, (symbol, number)
        assert row["bids"] == [[2000, 1000 * number]] + [[p * 20, 7000] for p in range(99, 90, -1)]
        assert row["asks"] == [[p * 20, 3000] for p in range(101, 111)]


def repeat(root, consumer):
    with (root / "trace").open("w") as trace, capture(root, "--mock-"+consumer+"-ms", "2",
            "--mock-market-limit", "128", "--mock-disk-limit", "128", trace=trace) as (port, channels, _):
        memory = []
        for cycle in range(12):
            start = 2 + cycle * 96
            last_update = 100 + start + 96 - 1
            channels["BTCUSDT"].put(b"".join(frame(payload("BTCUSDT", idx).encode())
                                             for idx in range(start, start + 96)))
            sample = wait(port, lambda lane: lane["L"] == (last_update if lane["symbol"] == "BTCUSDT" else 101)
                          and lane["market_queue"] == lane["disk_queue"] == 0)
            memory.append(sample["rss_bytes"] // 1024)
            btc = sample["symbols"][0]
            assert btc["recording_missing"] == btc["market_drops"] == 0
            assert max(btc["market_peak"], btc["disk_peak"]) <= 128
        print(json.dumps(dict(delay=consumer, rss_kib=memory, market_peak=btc["market_peak"],
                              disk_peak=btc["disk_peak"])), flush=True)
    views = map(json.loads, (root / "trace").read_text().splitlines())
    verify(root, "BTCUSDT", 1 + 12 * 96, [v for v in views if v["symbol"] == "BTCUSDT"])


def cpu(pid):
    ticks = {}
    for task in Path(f"/proc/{pid}/task").iterdir():
        try:
            columns = (task / "stat").read_text().split()
            ticks[task.name] = int(columns[13]) + int(columns[14])
        except FileNotFoundError:
            pass
    return ticks


def ramp(root, rates, *options):
    counts = dict.fromkeys(symbols, 1)
    with capture(root, *options) as (port, channels, pid):
        for rate in rates:
            before = cpu(pid)
            start = time.monotonic()
            # 每 10 ms 发一组，ETH、SOL 恒定每 100 ms 各一条。
            for step in range(200):
                for symbol, channel in channels.items():
                    speed = rate if symbol == "BTCUSDT" else 10
                    amount = (step + 1) * speed // 100 - step * speed // 100
                    if amount:
                        first = counts[symbol] + 1
                        channel.put(b"".join(frame(payload(symbol, i).encode()) for i in range(first, first + amount)))
                        counts[symbol] += amount
                time.sleep(max(0, start + (step + 1) * .01 - time.monotonic()))
            current = request(port, "/health")
            elapsed = time.monotonic() - start
            seconds = [(value - before[tid]) / os.sysconf("SC_CLK_TCK")
                       for tid, value in cpu(pid).items() if tid in before]
            fields = ("symbol", "received", "market_queue", "market_peak", "disk_peak", "market_drops",
                      "recording_missing", "queue_us", "processing_p99_us", "sync_round", "reconnects")
            print(json.dumps(dict(target=rate, elapsed=elapsed, sent=counts, utc_ms=current["now_ms"],
                                  cpu_pct=round(sum(seconds) * 100 / elapsed, 1),
                                  busiest_pct=round(max(seconds) * 100 / elapsed, 1),
                                  samples=[{k: view[k] for k in fields} for view in current["symbols"]])), flush=True)
            for other in current["symbols"][1:]:
                assert other["sync_round"] == 1 and other["valid"] and other["recording_missing"] == 0
                assert not other["reconnects"] and not other["market_drops"]
            if current["symbols"][0]["market_drops"]:
                break
        if options:
            assert current["symbols"][0]["market_drops"] > 0
        time.sleep(.5)
    for symbol in symbols[1:]:
        verify(root, symbol, counts[symbol])


if __name__ == "__main__":
    for consumer in ("market", "disk"):
        with TemporaryDirectory() as work:
            repeat(Path(work), consumer)
    with TemporaryDirectory() as work:
        ramp(Path(work), (10, 50, 100, 200, 400), "--mock-market-limit", "32", "--mock-market-ms", "10")
    with TemporaryDirectory() as work:
        ramp(Path(work), (1000, 4000, 8000, 16000, 32000, 64000))
