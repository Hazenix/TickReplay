from concurrent.futures import ThreadPoolExecutor
from live_fixture import Exchange, Feed, frame, delta
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

exe = sys.argv[1]


def run(handler, duration=900, *options, success=True):
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        with Exchange(root, handler) as exchange:
            result = subprocess.run([exe, 'live', root / 'capture', *exchange.options, '--mock-fast',
                                     *options, '--duration-ms', str(duration)], capture_output=True,
                                    text=True, timeout=8)
            assert (result.returncode == 0) == success, (result.stderr, result.stdout)
        views = list(map(json.loads, result.stdout.splitlines()))
        if views:
            assert [v['record'] for v in views] == list(range(1, len(views)+1))
            history = root / 'capture' / views[0]['batch'] / 'BTCUSDT'
            stored = subprocess.check_output([exe, 'replay', history], text=True)
            replay = list(map(json.loads, stored.splitlines()))
            for key in ['record', 'connection', 'type', 'L', 'valid', 'reason']:
                assert [v[key] for v in views] == [r[key] for r in replay], key
        return views, exchange.paths, result.stderr


class Ready(Feed):
    def snapshot(self, symbol):
        self.send_json({"lastUpdateId": 100, "bids": [["100.05", "0.012"]], "asks": [["101", "0.008"]]})

    def stream(self, symbol):
        self.wfile.write(frame(delta(symbol)))
        self.rfile.read(1)


class Disconnect(Ready):
    def stream(self, symbol):
        if self.server.paths.count(self.path) > 1:
            return super().stream(symbol)
        self.wfile.write(frame(delta(symbol)))
        time.sleep(.25)
        self.wfile.write(frame(b'\x03\xe8', 8))


def disconnect():
    views, paths, errors = run(Disconnect)
    assert {v['connection'] for v in views if v['valid']} == {1, 2}, (views, errors)
    lost = next(v for v in views if v['type'] == 'disconnect')
    assert not lost['valid'] and lost['L'] == 101 and lost['last_trusted_record'] < lost['record']
    recovery = next(v['recovery'] for v in views if v['connection'] == 2 and v['valid'])
    assert views[-1]['last_recovery'] == recovery
    assert recovery['invalid_ms'] == lost['mono_ms'] and recovery['total_ms'] >= 50
    assert sum(recovery[k] for k in ['wait_ms', 'subscribe_ms', 'snapshot_ms', 'catch_up_ms']) == recovery['total_ms']


class RetryAfter(Ready):
    def snapshot(self, symbol):
        if self.server.paths.count(self.path) == 1:
            self.server.limited = time.monotonic()
            self.send_json({"code": -1003}, code=429, retry=1)
        elif time.monotonic() - self.server.limited < 1:
            self.send_json({}, code=403)
        else:
            super().snapshot(symbol)

    def stream(self, symbol):
        self.wfile.write(frame(delta(symbol)))
        try:
            for _ in range(10):
                time.sleep(.2)
                self.wfile.write(frame(b'ping', 9))
        except OSError:
            pass


class Blocked(Ready):
    def metadata(self, symbol):
        self.send_json({}, code=451)


class HandshakeBlocked(Ready):
    def do_GET(self):
        self.server.paths.append(self.path)
        self.send_json({}, code=403)


def rate_limit():
    views, paths, errors = run(RetryAfter, 1750)
    assert 'HTTP 429' in errors and 'silent' in errors and any(v['valid'] for v in views), errors
    assert sum('/depth?' in p for p in paths) == 2 and sum(p.startswith('/ws/') for p in paths) == 1
    assert all(v['gap_count'] == 0 for v in views)
    for handler, code in [(Blocked, 451), (HandshakeBlocked, 403)]:
        views, paths, errors = run(handler, success=False)
        assert f'HTTP {code}' in errors and paths.count('/ws/btcusdt@depth@100ms') == 1, errors


class FirstMissing(Ready):
    def stream(self, symbol):
        if self.server.paths.count(self.path) == 1:
            self.rfile.read(1)
        else:
            super().stream(symbol)


class LateSnapshot(Ready):
    def stream(self, symbol):
        if self.server.paths.count(self.path) == 1:
            self.wfile.write(frame(delta(symbol)))
            time.sleep(.15)
        else:
            super().stream(symbol)

    def snapshot(self, symbol):
        if self.server.paths.count(self.path) == 1:
            time.sleep(.36)
            self.send_json({"lastUpdateId": 999, "bids": [], "asks": []})
        else:
            super().snapshot(symbol)


def timeouts():
    for handler, duration, options, stage in [
        (FirstMissing, 1050, [], 'first depth timeout'),
        (Ready, 1340, [], 'read timeout'),
        (Ready, 870, ['--rotate-ms', '500'], 'planned_rotation'),
        (LateSnapshot, 830, [], 'read'),
    ]:
        views, paths, errors = run(handler, duration, *options)
        assert stage in errors and any(v['valid'] and v['connection'] == 2 for v in views), errors
        if handler == LateSnapshot:
            stale = next(v for v in views if v['disposition'] == 'stale')
            assert stale['connection'] == 1 and stale['active_connection'] == 2 and stale['L'] == 101


class HandshakeFault(Ready):
    def do_GET(self):
        self.send_json({}, code=503)


def network_errors():
    for handler, stage, options in [(HandshakeFault, 'WebSocket handshake', []), (Ready, 'DNS', ['--mock-dns-error'])]:
        views, paths, errors = run(handler, 530, *options, success=False)
        assert stage in errors and not views, errors
        delays = [item["retry_ms"] for item in map(json.loads, errors.splitlines()) if "retry_ms" in item]
        assert len(delays) >= 3 and all(50 << n <= delay <= 60 << n for n, delay in enumerate(delays)), delays

    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        with Exchange(root) as exchange:
            options = exchange.options
        failed = subprocess.run([exe, 'live', root / 'capture', *options, '--duration-ms', '200'],
                                capture_output=True, text=True, timeout=4)
        initial = next(item for item in map(json.loads, failed.stderr.splitlines()) if "retry_ms" in item)
        assert failed.returncode and 'TCP' in initial['reason'] and 1000 <= initial['retry_ms'] <= 1200, failed


with ThreadPoolExecutor(4) as pool:
    jobs = [pool.submit(check) for check in (disconnect, rate_limit, timeouts, network_errors)]
    for job in jobs:
        job.result()
