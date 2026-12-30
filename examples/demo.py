"""离线演示用回环 TLS 行情源。所有价格、数量和事件时间均为合成数据。"""
import json
from pathlib import Path
import math
import subprocess
import sys
import time
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from live_fixture import Exchange, Feed, frame

anchors = {"BTCUSDT": 61234, "ETHUSDT": 2438, "SOLUSDT": 146}


def side(price, direction, seq):
    return [[str(price + direction * level), f"{0.5 + level * .16 + abs(math.sin(level + seq * .15)):.3f}"]
            for level in range(18)]


def snapshot(symbol):
    price = anchors[symbol]
    return dict(lastUpdateId=100, bids=side(price, -1, 0), asks=side(price + 1, 1, 0))


def updates(symbol):
    price = previous = anchors[symbol]
    sequence = 0
    while True:
        best = price - int(2 + 2 * math.sin(sequence * .17))
        removed = [[str(p), "0"] for p in range(best + 1, previous + 1)]
        yield dict(e="depthUpdate", s=symbol, E=1_700_000_000_000 + sequence * 1000,
                   U=100 if not sequence else sequence + 101, u=sequence + 101,
                   b=removed + side(best, -1, sequence), a=side(price + 1, 1, sequence + 5))
        previous = best
        sequence += 1


class SyntheticFeed(Feed):
    def snapshot(self, symbol):
        self.send_json(snapshot(symbol))

    def stream(self, symbol):
        try:
            for body in updates(symbol):
                self.wfile.write(frame(json.dumps(body).encode()))
                time.sleep(.1)
        except OSError:
            return


def register_examples(binary, root):
    from itertools import islice
    examples = Path(__file__).resolve().parent
    symbol = "ETHUSDT"
    rows = [f"{body['E']}\t1\t1\tdelta\t{json.dumps(body)}\n" for body in islice(updates(symbol), 61)]
    rows.insert(1, f"1700000000000\t1\t1\tsnapshot\t{json.dumps(snapshot(symbol))}\n")
    subprocess.run([binary, "record", root / "eth", symbol, "1", "0.001"],
                   text=True, input="".join(rows), stdout=subprocess.DEVNULL, check=True)
    subprocess.run([binary, "record", root / "btc"], input=(examples / "seven.tsv").read_bytes(),
                   stdout=subprocess.DEVNULL, check=True)
    registry = root / "datasets.json"
    registry.write_text(json.dumps([
        dict(id="btc-gap", type="recording", symbol="BTCUSDT", path=str(root / "btc")),
        dict(id="eth-minute", type="recording", symbol=symbol, path=str(root / "eth")),
        dict(id="eth-csv", type="csv", symbol=symbol, path=str(examples / "snapshots.csv"),
             market="spot", tick="0.5", step="0.01")]))
    return registry


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, Exchange(Path(tmp), SyntheticFeed) as exchange:
        options = sys.argv[3:]
        if "--web" in options and "--datasets" not in options:
            options.extend(["--datasets", register_examples(sys.argv[1], Path(tmp))])
        with subprocess.Popen([sys.argv[1], "live", sys.argv[2], *exchange.options, *options]) as capture:
            try:
                raise SystemExit(capture.wait())
            except KeyboardInterrupt:
                # subprocess.call 会在很短的等待后强杀子进程，不能让最后一段失去确认。
                capture.terminate()
                raise SystemExit(capture.wait())
