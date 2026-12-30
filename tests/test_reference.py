"""用顺序表重算每次变更，独立于 C++ 的有序价位表和增量滑动窗口。"""
import json
from collections import deque
import random
from pathlib import Path
from tempfile import TemporaryDirectory
from test_integrity import verify
from test_record import run
from test_seek import seek


def synthetic(count):
    rng = random.Random(12348)
    position = 101
    number = 2
    first = dict(e="depthUpdate", s="BTCUSDT", U=98, u=position, E=1000, b=[["100", "7"]], a=[])
    yield first
    yield dict(lastUpdateId=100, bids=[[str(p), "1"] for p in range(50, 101)],
               asks=[[str(p), "2"] for p in range(101, 152)])
    for _ in range(count):
        updates = [[], []]
        for _ in range(rng.randrange(1, 6)):
            side = rng.randint(0, 1)
            price = rng.randrange(101, 165) if side else rng.randrange(35, 101)
            size = rng.choice([0, 0, 0, 1, 2, 3, 4, 500])
            updates[side].append([str(price), str(size)])
        event = dict(e="depthUpdate", s="BTCUSDT", U=position + rng.choice([0, 1]),
                     u=position + rng.choice([1, 3, 4]), E=1000 + number * 97, b=updates[0], a=updates[1])
        position = event["u"]
        yield event
        number += 1
        if rng.random() < 0.1:
            yield event
            number += 1


def apply(levels, changes):
    for price, size in changes:
        levels[:] = [old for old in levels if old[0] != int(price)]
        if int(size):
            levels.append([int(price), int(size)])


def average(history):
    end = history[-1][0]
    start = end - 60000
    if start < history[0][0]:
        return None
    total = 0
    for time, spread in reversed(history):
        total += (end - max(time, start)) * spread
        if time <= start:
            break
        end = time
    return total / 60000


def line(i, event):
    kind = "snapshot" if i == 1 else "delta"
    return f"{100000 + i * 97}\t1\t1\t{kind}\t" + json.dumps(event, separators=(",", ":"))


def reference(messages):
    # 合成源有效批次相隔至少 97 ms，保留跨越窗口的前一批即可。
    history = deque(maxlen=621)
    bids, asks = [], []
    last, version = 100, 0
    for i, event in enumerate(messages):
        identity = dict(symbol="BTCUSDT", record=i+1, receive_ms=100000+i*97,
                        raw=line(i, event).split("\t", 4)[-1],
                        U=event.get("U", 100), u=event.get("u", 100), gap_count=0, gaps=[])
        if i == 0:
            first = event
            fields = dict(mid_price=None, mid_twice=None, spread=None, imbalance5=None, avg_spread_60s=None)
            yield dict(**identity, valid=False, version=0, L=0, bids=[], asks=[], known_bids=[], known_asks=[],
                       **fields, feature_ready=False, feature_reasons=dict.fromkeys(fields, "invalid_book"))
            continue
        if i == 1:
            apply(bids, event["bids"])
            apply(asks, event["asks"])
            event = first
        if event["u"] > last:
            assert event["U"] <= last+1 <= event["u"]
            apply(bids, event["b"])
            apply(asks, event["a"])
            last = event["u"]
            bids.sort(reverse=True)
            asks.sort()
            history.append((event["E"], asks[0][0] - bids[0][0]))
            version += 1
        buy = sum(qty for price, qty in bids[:5])
        sell = sum(qty for price, qty in asks[:5])
        mean = average(history)
        twice = bids[0][0] + asks[0][0]
        yield dict(**identity, valid=True, L=last, version=version, bids=bids[:10], asks=asks[:10],
                   known_bids=list(bids), known_asks=list(asks), spread=history[-1][1],
                   avg_spread_60s=mean, imbalance5=(buy - sell) / (buy + sell),
                   mid_price=twice/2, mid_twice=twice, feature_event_ms=history[-1][0],
                   feature_ready=mean is not None, feature_reasons={} if mean is not None else {"avg_spread_60s":"warming"})


def check_recording(path):
    messages = list(synthetic(3000))
    rows = [line(i, event) for i, event in enumerate(messages)]
    captured = run("record", path, "--segment-bytes", "55000", rows=rows)
    replayed = run("replay", path, "--known")
    assert len(captured) == len(replayed) == len(messages) == 3281
    for i, expected in enumerate(reference(messages)):
        verify(replayed[i], **expected)
        bids = expected.pop("known_bids")
        asks = expected.pop("known_asks")
        verify(captured[i], **expected)
        if i in (1, 2, 119, 621, 1082, 1854, 1890, 2490, 2500, 3245, 3280):
            verify(seek(path, 100000 + i * 97), known_bids=bids, known_asks=asks, **captured[i])
    assert captured[-1]["version"] == 3001


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        check_recording(Path(directory) / "sample")
