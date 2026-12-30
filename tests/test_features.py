"""以手算价格、数量与事件时间核对特征，单位为 tick 和毫秒。"""
import json
from test_book import book, check, delta, snapshot, remove


def update(record, first, last, event, asks=(), bids=(), sync=1):
    return f"{record}\t1\t{sync}\tdelta\t" + json.dumps(
        dict(e="depthUpdate", s="BTCUSDT", U=first, u=last, E=event, a=asks, b=bids))


def initial(record, last, sync=1):
    return f"{record}\t1\t{sync}\tsnapshot\t" + json.dumps(dict(
        lastUpdateId=last,
        bids=[[str(p), "3"] for p in range(96, 101)],
        asks=[[str(p), "1"] for p in range(101, 109)]))


start = [update(1, 98, 101, 0), initial(2, 100)]
if __name__ == "__main__":
    waiting, first = book(start)
    check(waiting, valid=False, feature_ready=False, mid_price=None, spread=None,
          imbalance5=None, avg_spread_60s=None, feature_event_ms=None)
    check(first, mid_price=100.5, mid_twice=201, spread=1, imbalance5=.5, feature_event_ms=0,
          feature_version=1, warming=True, feature_ready=False, avg_spread_60s=None,
          feature_reasons={"avg_spread_60s": "warming"})
    short = book([delta, snapshot, remove])[-1]
    check(short, mid_price=100.5, spread=3, imbalance5=None)
    assert short["feature_reasons"]["imbalance5"] == "insufficient_depth"
    empty = book([delta, snapshot, remove, update(4, 104, 104, 1000, bids=[["99", "0"]])])[-1]
    check(empty, mid_price=None, imbalance5=None, spread=None, avg_spread_60s=None)
    assert empty["feature_reasons"]["spread"] == "missing_side"
    crossed = book(start + [update(3, 102, 102, 5000, bids=[["102", "3"]])])[-1]
    check(crossed, mid_price=None, imbalance5=None, spread=None, avg_spread_60s=None)
    assert crossed["feature_reasons"]["spread"] == "crossed_book"

    widen = update(60_002, 102, 102, 20_000, asks=[["101", "0"], ["102", "0"], ["103", "0"]])
    weighted = start + [widen, update(60_003, 103, 103, 60_000), update(60_004, 104, 104, 65_000)]
    views = book(weighted)
    check(views[2], spread=4, warming=True, avg_spread_60s=None, feature_event_ms=20_000)
    check(views[3], spread=4, warming=False, feature_ready=True, feature_reasons={}, avg_spread_60s=3)
    check(views[4], avg_spread_60s=3.25)
    same = book(start + [widen, widen, update(60_003, 103, 103, 20_000, asks=[["102", "1"]]),
                         update(60_004, 104, 104, 80_000)])
    check(same[3], version=2, feature_event_ms=20_000)
    check(same[5], avg_spread_60s=2)
    reversed_time = book(weighted + [update(60_005, 105, 105, 1_000),
                                     update(60_006, 106, 106, 60_999), update(60_007, 107, 107, 61_000)])
    check(reversed_time[-3], L=105, valid=True, time_reversed=True, avg_spread_60s=None, warming=True,
          feature_reasons={"avg_spread_60s": "time_reversed"})
    check(reversed_time[-2], warming=True, time_reversed=False, avg_spread_60s=None)
    check(reversed_time[-1], warming=False, avg_spread_60s=4)
    gap = book(weighted + [update(60_005, 110, 111, 70_000), update(60_006, 112, 114, 73_000, sync=2),
                           initial(60_007, 113, 2), update(60_008, 115, 115, 132_999, sync=2),
                           update(60_009, 116, 116, 133_000, sync=2)])
    check(gap[-5], valid=False, avg_spread_60s=None, spread=None, warming=False)
    check(gap[-3], valid=True, feature_event_ms=73_000, avg_spread_60s=None, warming=True)
    check(gap[-2], warming=True, avg_spread_60s=None)
    check(gap[-1], warming=False, avg_spread_60s=1)
    bridge = book([start[0], update(2, 102, 102, 60_000), initial(3, 100)])
    check(bridge[-1], feature_event_ms=60_000, avg_spread_60s=None, warming=True)

    from test_record import run, Path, TemporaryDirectory
    from test_seek import seek
    import subprocess
    import sys
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "weighted"
        views = run("record", path, rows=weighted)
        assert run("replay", path) == views
        for ms, expected in ((60_003, views[3]), (60_004, views[4])):
            check(seek(path, ms), checkpoint=3, **expected)
        fields = ("mid_price", "spread", "imbalance5", "avg_spread_60s", "feature_reasons")
        for speed in ("full", "100000"):
            events = run("play", path, "--speed", speed)
            for event, expected in zip(events, views):
                check(event, **{k: expected[k] for k in fields})
        with subprocess.Popen([sys.argv[1], "play", path, "--paused"], text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE) as paused:
            lines, _ = paused.communicate("step\n" * len(views), timeout=5)
            events = [event for event in map(json.loads, lines.splitlines()) if event["kind"] == "event"]
            assert len(events) == len(views)
            for event, expected in zip(events, views):
                check(event, **{k: expected[k] for k in fields})
        sparse = Path(tmp) / "samples.csv"
        sparse.write_text("market,time_ms,symbol,snapshot_id,side,price,quantity\n"
                          "spot,1000,BTCUSDT,A,bid,100,1\nspot,1000,BTCUSDT,A,ask,101,2\n")
        sample, = run("csv", sparse, "BTCUSDT", "spot", "UTC", "ms", "1", "1")
        assert sample["mid_price"] == 100.5 and sample["feature_reasons"]["avg_spread_60s"] == "sample_only"

    removed = book(start + [update(3, 102, 102, 0,
                    bids=[[str(p), "0"] for p in range(96, 101)],
                    asks=[[str(p), "0"] for p in range(101, 109)])])[-1]
    # 零量删除价位，两侧总量均为零的输入在计算前已经没有可信档位。
    check(removed, bids=[], asks=[], imbalance5=None)
    assert removed["feature_reasons"]["imbalance5"] == "missing_side"
