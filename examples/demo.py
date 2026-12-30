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


class SyntheticFeed(Feed):
    def snapshot(self, symbol):
        price = anchors[symbol]
        self.send_json({"lastUpdateId": 100, "bids": side(price, -1, 0), "asks": side(price + 1, 1, 0)})

    def stream(self, symbol):
        price = anchors[symbol]
        sequence = 0
        previous = price
        try:
            while True:
                best = price - int(2 + 2 * math.sin(sequence * .17))
                updates = [[str(p), "0"] for p in range(best + 1, previous + 1)]
                body = dict(e="depthUpdate", s=symbol, E=1_700_000_000_000 + sequence * 1000,
                            U=100 if not sequence else sequence + 101, u=sequence + 101,
                            b=updates + side(best, -1, sequence), a=side(price + 1, 1, sequence + 5))
                self.wfile.write(frame(json.dumps(body).encode()))
                previous = best
                sequence += 1
                time.sleep(.1)
        except OSError:
            return


if __name__ == "__main__":
    with TemporaryDirectory() as tmp, Exchange(Path(tmp), SyntheticFeed) as exchange:
        raise SystemExit(subprocess.call([sys.argv[1], "live", sys.argv[2], *exchange.options, *sys.argv[3:]]))
