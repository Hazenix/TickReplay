"""外部快照只能还原采样点，不能推断采样点之间的增量。"""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

header = 'market,time_ms,symbol,snapshot_id,side,price,quantity\n'
rows = '''spot,1000,ETHUSDT,a,bid,98,0.03
spot,1000,BTCUSDT,a,bid,900,0.002
spot,1500,ETHUSDT,b,ask,99.5,0.01
spot,1000,ETHUSDT,a,ask,102.5,0.07
spot,1000,ETHUSDT,a,bid,99.5,0.11
spot,1000,ETHUSDT,a,ask,100.5,0.04
spot,1500,ETHUSDT,b,bid,99,0.09
'''


def run(content, symbol='ETHUSDT', zone='UTC', unit='ms'):
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / 'depth.csv'
        path.write_text(content)
        return subprocess.run([sys.argv[1], 'csv', path, symbol, 'spot', zone, unit, '0.5', '0.01'],
                              capture_output=True, text=True)


result = run(header + rows)
assert result.returncode == 0, result.stderr
first, second = map(json.loads, result.stdout.splitlines())
for view, sample, time in [(first, 'a', 1000), (second, 'b', 1500)]:
    assert view['symbol'] == 'ETHUSDT' and view['market'] == 'spot', view
    assert view['source'] == 'external_snapshot' and view['snapshot_id'] == sample, view
    assert view['sample_ms'] == time and view['incremental'] is False, view
    assert all(view.get(field) is None for field in ('U', 'u', 'L')), view
assert first['bids'] == [[199, 11], [196, 3]] and first['asks'] == [[201, 4], [205, 7]], first
assert second['bids'] == [[198, 9]] and second['asks'] == [[199, 1]], second


def rejected(content, issue, **options):
    result = run(content, **options)
    assert result.returncode and not result.stdout and issue in result.stderr, (issue, result)


for incorrect in ('wrong,1500,ETHUSDT,b,bid,99,0.09', 'spot,1500,ETHUSDT,b,bid,99',
                  'spot,1500,ETHUSDT,,bid,99,0.09', 'spot,1500,ETHUSDT,b,sell,99,0.09',
                  'spot,1500,ETHUSDT,b,bid,99.1,0.09', 'spot,1500,ETHUSDT,b,bid,99,0.091',
                  'spot,1500,ETHUSDT,b,bid,0,0.09', 'spot,1500,ETHUSDT,b,bid,99,0',
                  'spot,1500,ETHUSDT,b,bid,99,-1', 'spot,1501,ETHUSDT,b,bid,99,0.09',
                  'spot,1500ms,ETHUSDT,b,bid,99,0.09', 'spot,1500,ETHUSDT,b,ask,99.5,0.32',
                  'spot,1500,ETHUSDT,b,bid,99,0.09,extra'):
    rejected(header + rows.replace('spot,1500,ETHUSDT,b,bid,99,0.09', incorrect), 'line=8')

for columns in ('market,time_ms,symbol,price,quantity', 'time_ms,symbol,open,high,low,close,volume',
                'market,time,symbol,snapshot_id,side,price,quantity', 'market,time_ms,symbol,side'):
    rejected(columns + '\n' + rows, 'L2 snapshots required')
rejected(header + rows, 'UTC ms', zone='local')
rejected(header + rows, 'UTC ms', unit='us')
rejected(header + rows, 'one symbol', symbol='ETHUSDT,BTCUSDT')
rejected(header + rows, 'no snapshots', symbol='SOLUSDT')
rejected(header + rows.replace(',a,bid,', ', ,bid,'), 'line=2')
rejected(header + rows.replace('ETHUSDT', 'ETH/USDT'), 'line=2')

deep = header + ''.join(f'spot,1,ETHUSDT,1,bid,{p},1\n' for p in range(89, 101))
book = json.loads(run(deep.replace('\n', '\r\n')).stdout)
assert book['bids'] == [[p * 2, 100] for p in range(100, 90, -1)] and not book['asks'], book
