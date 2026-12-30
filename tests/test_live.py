from live_fixture import Exchange, delta
import json
from pathlib import Path
import subprocess
import sys
import tempfile

exe = sys.argv[1]
with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    command = [exe, "live", root / "capture"]
    with Exchange(root) as exchange:
        result = subprocess.run([*command, *exchange.options, "--duration-ms", "1800"],
                                capture_output=True, text=True, timeout=8)
        assert result.returncode == 0, result.stderr
        assert exchange.paths == ['/ws/btcusdt@depth@100ms', '/api/v3/exchangeInfo?symbol=BTCUSDT',
                                  '/api/v3/depth?symbol=BTCUSDT&limit=1000',
                                  '/api/v3/depth?symbol=BTCUSDT&limit=1000'], exchange.paths
        assert exchange.pong == b'pong-test'
    views = list(map(json.loads, result.stdout.splitlines()))
    valid = [v for v in views if v['valid']]
    assert valid and all(v['L'] == 101 and v['bids'] == [[2001, 7], [1980, 4]] for v in valid), views
    assert any(v['disposition'] == 'old_snapshot' and not v['valid'] for v in views)
    assert all(v['recording'] == 'recording' and v['source'] == 'mock' for v in views)
    history = root / "capture" / views[0]['batch'] / 'BTCUSDT'
    replay = subprocess.check_output([exe, 'replay', history], text=True)
    stored = list(map(json.loads, replay.splitlines()))
    assert [v['raw'] for v in stored if v['type'] == 'delta'] == [delta('BTCUSDT').decode()]
    assert len(stored) == len(views), (stored, views)
    for snapshot, view in zip(stored, views):
        for key in ['type', 'receive_ms', 'connection', 'round', 'tick', 'step', 'record', 'L', 'valid', 'bids', 'asks']:
            assert snapshot[key] == view[key], (key, snapshot, view)

    denied = subprocess.run(command, capture_output=True, text=True, timeout=2)
    assert denied.returncode and 'Confirm user and server regions' in denied.stderr
    with Exchange(root, name='wrong.invalid') as exchange:
        bad_tls = subprocess.run([*command, *exchange.options, '--duration-ms', '400'],
                                 capture_output=True, text=True, timeout=4)
        assert bad_tls.returncode and 'TLS' in bad_tls.stderr and not exchange.paths, bad_tls.stderr
    assert all('raw' not in view for view in views)
