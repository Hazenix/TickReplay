"""三路走真实回环 TLS，按标的核对录制、缺口隔离和消费滞后。"""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from live_fixture import Exchange, Feed, frame

exe = sys.argv[1]
prices = {'BTCUSDT': 100, 'ETHUSDT': 90, 'SOLUSDT': 80}


class Multi(Feed):
    def snapshot(self, symbol):
        price = prices[symbol]
        last = 100 if self.server.paths.count(self.path) == 1 else 111
        self.send_json({'lastUpdateId': last, 'bids': [[str(price), '1']], 'asks': [[str(price+1), '1']]})

    def stream(self, symbol):
        try:
            for n in range(20):
                pos = 101 + n
                if symbol == 'BTCUSDT' and n >= 7:
                    pos += 2
                payload = json.dumps(dict(e="depthUpdate", s=symbol, E=10000*n,
                                          U=98 if not n else pos, u=pos,
                                          b=[[str(prices[symbol]), str(n+1)]], a=[]))
                self.wfile.write(frame(payload.encode()))
                time.sleep(.05)
            self.rfile.read(1)
        except OSError:
            pass


def collect(handler, *options):
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        with Exchange(root, handler) as exchange:
            result = subprocess.run([exe, 'live', root / 'capture', *exchange.options, '--all',
                                     '--mock-fast', *options, '--duration-ms', '1300'],
                                    capture_output=True, text=True, timeout=8)
            assert result.returncode == 0, result.stderr
            assert sum(path.startswith('/ws/') for path in exchange.paths) == 3, exchange.paths
        views = list(map(json.loads, result.stdout.splitlines()))
        batches = {v['batch'] for v in views}
        assert len(batches) == 1 and {v['symbol'] for v in views} == prices.keys()
        folder = root / 'capture' / batches.pop()
        by_symbol = {}
        for symbol, price in prices.items():
            current = [v for v in views if v['symbol'] == symbol]
            by_symbol[symbol] = current
            if symbol == 'BTCUSDT' and '--mock-market-limit' in options:
                from test_record import run
                from test_seek import seek
                path = folder / symbol
                stored = run("replay", path)
                resumed = next(v for v in stored if "recording_gap_first" in v)
                first, last = resumed["recording_gap_first"], resumed["recording_gap_last"]
                assert resumed["recording_gap_reason"] == "market_queue_full"
                assert first <= last and resumed["record"] == last + 1
                assert not any(first <= v["record"] <= last for v in stored)
                gap = seek(path, resumed["receive_ms"] - 1)
                assert gap["reason"] == "recording_gap" and not gap["valid"] and gap["unknown"] == [first,last]
                assert gap["recording_gap_reason"] == "market_queue_full"
                continue
            replay = subprocess.check_output([exe, 'replay', folder / symbol], text=True)
            stored = list(map(json.loads, replay.splitlines()))
            assert stored and all(v['symbol'] == symbol for v in stored)
            assert all(json.loads(v['raw'])['s'] == symbol for v in stored if v['type'] == 'delta')
            assert any((folder / symbol).glob("*.cp"))
            for key in ['record', 'L', 'valid', 'bids', 'asks', 'avg_spread_60s']:
                assert [v[key] for v in current] == [v[key] for v in stored], (symbol, key)
            assert all(v['bids'][0][0] == price * 20 for v in current if v['valid'])
            if symbol != 'BTCUSDT':
                assert current[-1]['L'] == 120 and current[-1]['gap_count'] == 0, current[-1]
                assert current[-1]['recording_missing'] == 0 and current[-1]['market_drops'] == 0
                assert current[-2]['avg_spread_60s'] == 20
                assert current[-1]['market_peak'] > 0 and current[-1]['queue_us'] >= 0
                assert current[-1]['processing_p99_us'] >= current[-1]['processing_p50_us'] >= 0
        return by_symbol, result.stderr


views, errors = collect(Multi, '--mock-disk-ms', '6')
btc = views['BTCUSDT']
lost = next(v for v in btc if v['reason'] == 'gap' and not v['valid'])
ready = next(v for v in btc if v['valid'] and v['sync_round'] == 2)
recovery = ready['recovery']
assert btc[-1]['last_recovery'] == recovery and btc[-1]['last_sync_ms'] == recovery['total_ms']
assert recovery['invalid_ms'] == lost['mono_ms'] and recovery['subscribe_ms'] == 0
assert recovery['total_ms'] == ready['mono_ms'] - lost['mono_ms'] > 0
stages = [recovery[k] for k in ('wait_ms', 'subscribe_ms', 'snapshot_ms', 'catch_up_ms')]
assert min(stages) >= 0 and sum(stages) == recovery['total_ms']
assert any(v['valid'] and v['sync_round'] == 2 and v['L'] == 122 for v in btc)


class Burst(Multi):
    def stream(self, symbol):
        if symbol != 'BTCUSDT':
            return super().stream(symbol)

        def update(first, last):
            return frame(json.dumps(dict(e="depthUpdate", s=symbol, E=last * 1000, U=first, u=last,
                                         b=[["100", "7"]], a=[])).encode())

        self.wfile.write(update(98, 101))
        time.sleep(.37)
        self.wfile.write(update(102, 102) * 600)
        time.sleep(.24)
        self.wfile.write(update(103, 112))
        time.sleep(.2)
        self.wfile.write(update(113, 113))
        self.rfile.read(1)


views, errors = collect(Burst, '--mock-market-limit', '6', '--mock-market-ms', '10')
btc = views['BTCUSDT']
assert 'unconfirmed_market' in errors and any(v['valid'] and v['L'] == 101 for v in btc)
overflow = next(i for i, v in enumerate(btc) if v['reason'] == 'market_queue_full')
assert not any(v['valid'] and v['sync_round'] == 1 for v in btc[overflow:])
assert any(v['valid'] and v['sync_round'] > 1 and v['L'] == 113 for v in btc[overflow:])
assert btc[-1]['market_peak'] <= 6 and btc[-1]['market_drops'] > 0
for symbol, snapshots in views.items():
    print(symbol, {field: snapshots[-1][field] for field in
                   ['market_peak', 'disk_peak', 'market_drops', 'recording_missing', 'processing_p99_us']},
          'max_queue_us', max(v['queue_us'] for v in snapshots))

# 标准输出没有消费者，也不能阻止行情处理、写盘和关闭。
with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    with Exchange(root, Burst) as exchange:
        with subprocess.Popen([exe, 'live', root / 'capture', *exchange.options, '--all', '--mock-fast',
                               '--duration-ms', '1300'], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
            try:
                assert process.wait(timeout=4) == 0
            finally:
                if process.poll() is None:
                    process.kill()
    folder, = (root / "capture").iterdir()
    for symbol in prices:
        stored = subprocess.check_output([exe, 'replay', folder / symbol], text=True)
        assert json.loads(stored.splitlines()[-1])['L'] == (113 if symbol == 'BTCUSDT' else 120)
