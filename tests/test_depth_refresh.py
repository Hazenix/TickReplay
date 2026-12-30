"""只有同一轮可衔接的补深快照可以扩展连续覆盖；回放与定位走相同路径。"""
import json
from live_fixture import Exchange, Feed, frame
import time
from test_record import run, Path, TemporaryDirectory
from test_seek import seek
from test_book import book


def snapshot(position, count, price=100):
    return dict(lastUpdateId=position, bids=[[str(price - i), "1"] for i in range(count)],
                asks=[[str(price + i + 1), "2"] for i in range(count)])


def depth(last, bids=(), first=None, symbol="BTCUSDT"):
    return dict(e="depthUpdate", s=symbol, E=(last - 100) * 30000,
                U=last if first is None else first, u=last, b=bids, a=[])


def line(time, payload, generation="1\t1"):
    kind = "snapshot" if "lastUpdateId" in payload else "delta"
    return f"{time}\t{generation}\t{kind}\t" + json.dumps(payload)


class Refill(Feed):
    def stream(self, symbol):
        try:
            for n in range(48):
                last = n + 101
                self.server.positions[symbol] = last
                remove = symbol == "BTCUSDT" and n == 8
                payload = depth(last, [["100", "0"]] if remove else [], last if n else 98, symbol)
                self.wfile.write(frame(json.dumps(payload).encode()))
                time.sleep(.025)
            self.rfile.read(1)
        except OSError:
            pass

    def snapshot(self, symbol):
        order = self.server.paths.count(self.path)
        self.server.requests.append((symbol, order, time.monotonic()))
        if order == 1:
            self.send_json(snapshot(100, 10 if symbol == "BTCUSDT" else 2))
        elif symbol == "SOLUSDT":
            self.send_json(snapshot(100, 12, price=107))
        else:
            state = snapshot(self.server.positions[symbol] + 2, 14)
            if symbol == "BTCUSDT":
                state["bids"].pop(0)
            self.send_json(state)


class Priority(Refill):
    def snapshot(self, symbol):
        order = self.server.paths.count(self.path)
        self.server.requests.append((symbol, order, time.monotonic()))
        if symbol == "ETHUSDT" and order <= 2:
            # ETH 首次收到过旧快照，第二次尚未完成时，其他标的暂缓补深。
            time.sleep(.32)
            self.send_json(snapshot(97 if order == 1 else 100, 12))
            return
        if order == 1:
            self.send_json(snapshot(100, 2))
        else:
            self.send_json({}, code=429, retry=1)


class LateRefresh(Feed):
    def stream(self, symbol):
        self.server.positions[symbol] = 0
        for n in range(50):
            if self.server.positions[symbol] == -1:
                time.sleep(.04)
                return
            payload = depth(101 + n, first=98 if not n else 101 + n, symbol=symbol)
            self.wfile.write(frame(json.dumps(payload).encode()))
            if self.server.paths.count(self.path) > 1:
                break
            time.sleep(.025)
        self.rfile.read(1)

    def snapshot(self, symbol):
        order = self.server.paths.count(self.path)
        self.server.requests.append((symbol, order, time.monotonic()))
        if order == 2:
            self.server.positions[symbol] = -1
            time.sleep(.35)
            self.send_json(snapshot(999, 12, price=105))
        else:
            self.send_json(snapshot(100, 2))


def live(handler, duration, *options):
    with TemporaryDirectory() as temp:
        root = Path(temp)
        with Exchange(root, handler) as exchange:
            exchange.positions, exchange.requests = {}, []
            views = run("live", root / "capture", *exchange.options, "--mock-fast",
                        "--duration-ms", str(duration), *options)
        for symbol in exchange.positions:
            current = [view for view in views if view["symbol"] == symbol]
            stored = run("replay", root / "capture" / current[0]["batch"] / symbol)
            for key in ("record", "L", "valid", "version", "bid_coverage", "bids", "asks",
                        "feature_event_ms", "avg_spread_60s", "imbalance5"):
                assert [v[key] for v in current] == [v[key] for v in stored], (symbol, key)
        return views, exchange.requests


if __name__ == "__main__":
    first = [line(100, depth(101, first=98)), line(101, snapshot(100, 2))]
    deeper = line(102, snapshot(103, 12))
    waiting = line(60102, depth(102))
    cross = line(60103, depth(104, [["100", "0"], ["99", "3"]], first=103))
    rows = [*first, deeper, waiting, cross]
    views = book(rows)
    assert views[2]["version"] == 1 and views[2]["bid_coverage"] == "partial"
    assert views[3]["L"] == 102 and views[3]["imbalance5"] is None
    latest = views[-1]
    assert latest["bid_coverage"] == latest["ask_coverage"] == "full", latest
    assert latest["L"] == 104 and latest["version"] == 3 and latest["gap_count"] == 0
    assert latest["bids"][:2] == [[99, 3], [98, 1]] and latest["asks"][0] == [101, 2]
    assert latest["imbalance5"] == -3 / 17 and latest["avg_spread_60s"] == 1

    for response in [line(102, snapshot(100, 12)), line(102, snapshot(101, 12, price=101)),
                     line(102, snapshot(101, 12), "1\t0")]:
        limited = book([*first, response, waiting, cross])[-1]
        assert limited["bids"] == [[99, 3]] and limited["ask_coverage"] == "partial"
        assert limited["L"] == 104 and limited["valid"] and limited["version"] == 3

    repeated = book([*first, deeper, line(103, snapshot(101, 2)), waiting, cross])
    assert repeated[3]["disposition"] == "covered" and repeated[-1]["bid_coverage"] == "full"

    current = book([*first, line(102, snapshot(101, 12)), waiting])[-1]
    assert current["bid_coverage"] == "full" and current["L"] == 102 and current["version"] == 2
    reset = book([*first, deeper, "103\t1\t1\tdisconnect\tlost",
                  line(104, depth(102, first=100), "2\t1"), line(105, snapshot(101, 2), "2\t1"),
                  line(106, depth(103), "2\t1")])[-1]
    assert reset["L"] == 103 and reset["bid_coverage"] == "partial"

    with TemporaryDirectory() as temp:
        path = Path(temp) / "recording"
        captured = run("record", path, rows=rows + [line(120103, depth(105))])
        assert captured == run("replay", path)
        for instant, checkpoint in [(60103, 4), (120103, 6)]:
            located = seek(path, instant)
            assert located["checkpoint"] == checkpoint and located["bid_floor"] == 89
            for field in ("bids", "asks", "version", "L", "feature_event_ms", "imbalance5", "avg_spread_60s"):
                assert located[field] == captured[located["record"] - 1][field], field

    views, requests = live(Refill, 1730, "--all")
    assert [n for _, n, _ in requests[:3]] == [1, 1, 1], requests
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        observed = [v for v in views if v["symbol"] == symbol and v["valid"]]
        asked = [at for s, n, at in requests if s == symbol and n > 1]
        assert 1 <= len(asked) <= 2, requests
        assert all(later - earlier >= .85 for earlier, later in zip(asked, asked[1:]))
        assert all(v["sync_round"] == 1 for v in observed)
        assert any(v["bid_coverage"] == "partial" for v in observed)
        if symbol == "SOLUSDT":
            assert all(v["bid_coverage"] == "partial" and v["bids"][0][0] == 2000 for v in observed)
        else:
            assert len(asked) == 1
            assert observed[-1]["bid_coverage"] == observed[-1]["ask_coverage"] == "full"
            assert observed[-1]["bids"][0][0] == (1980 if symbol == "BTCUSDT" else 2000)
            assert observed[-1]["feature_ready"]

    views, requests = live(Priority, 1720, "--all")
    ordinary = next(t for s, n, t in requests if s == "ETHUSDT" and n == 2)
    refreshes = [t for s, n, t in requests if s != "ETHUSDT" and n > 1]
    assert len(refreshes) == 1 and refreshes[0] - ordinary >= .31, requests
    assert all(v["L"] == 148 and v["gap_count"] == 0 for v in views if v["type"] == "disconnect")
    assert not any(v["type"] == "disconnect" and v["reason"] != "stopped" for v in views)

    views, requests = live(LateRefresh, 1260)
    stale = next(v for v in views if v["type"] == "snapshot" and v["disposition"] == "stale")
    assert stale["connection"] == 1 and stale["active_connection"] == 2
    assert stale["L"] == 101 and stale["valid"] and stale["bid_coverage"] == "partial"
