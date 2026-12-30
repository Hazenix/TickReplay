"""通过 CLI 逐条检查行情发布，不依赖进程内状态。"""
import json
import subprocess
import sys


def book(rows, *args):
    result = subprocess.run([sys.argv[1], "book", *args], input="\n".join(rows) + "\n",
                            text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    views = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(views) == len(rows), (len(rows), len(views))
    return views


def check(view, **expected):
    for key, value in expected.items():
        if key not in view or view[key] != value:
            raise AssertionError(f"{view['symbol']} record={view['record']} "
                                 f"U={view['U']} u={view['u']} field={key} "
                                 f"expected={value!r} actual={view.get(key)!r}")


delta = '1000\t1\t1\tdelta\t{"e":"depthUpdate","E":900,"s":"BTCUSDT","U":98,"u":101,"b":[["100","7"]],"a":[]}'
snapshot = '1000\t1\t1\tsnapshot\t{"lastUpdateId":100,"bids":[["100","12"],["99","4"]],"asks":[["102","3"]]}'
remove = '1000\t1\t1\tdelta\t{"e":"depthUpdate","E":901,"s":"BTCUSDT","U":101,"u":103,"b":[["100","0"]],"a":[]}'

if __name__ == "__main__":
    waiting, first, duplicate, last = book([delta, snapshot, delta, remove])
    check(waiting, record=1, valid=False, version=0, bids=[], asks=[])
    check(first, record=2, valid=True, version=1, L=101, bids=[[100, 7], [99, 4]], asks=[[102, 3]])
    check(duplicate, record=3, valid=True, version=1, L=101, bids=[[100, 7], [99, 4]])
    check(last, record=4, valid=True, version=2, L=103, bids=[[99, 4]], asks=[[102, 3]])

    precision = ("BTCUSDT", "0.05000", "0.001")
    precise_delta = delta.replace('"100","7"', '"100.0500","0.007"')
    precise_snapshot = snapshot.replace('"100","12"', '"100.05","0.012"')
    check(book([precise_delta, precise_snapshot], *precision)[1],
          valid=True, bids=[[2001, 7], [1980, 4000]], asks=[[2040, 3000]])
    for bad_pair in ('"101","-1"', '"101.01","1"', '"101","0.0001"', '"101","9223372036854775808"',
                     '"0","7"', '"1e2","1"', '"101","-0"', '"101","1."'):
        bad = remove.replace('"a":[]', '"a":[[' + bad_pair + ']]')
        check(book([precise_delta, precise_snapshot, bad], *precision)[-1],
              valid=False, L=101, version=1, bids=[], asks=[])

    deep = '1000\t1\t1\tsnapshot\t' + json.dumps({
        "lastUpdateId": 100, "bids": [[str(price), "1"] for price in range(90, 101)],
        "asks": [[str(price), "1"] for price in range(111, 100, -1)]})
    delete_best = remove.replace('"a":[]', '"a":[["101","0"]]')
    sparse = '1001\t1\t1\tdelta\t{"e":"depthUpdate","E":902,"s":"BTCUSDT","U":104,"u":104,"b":[["99","0"],["50","9"]],"a":[]}'
    _, full, replaced, short = book([delta, deep, delete_best, sparse])
    check(full, bid_coverage="full", ask_coverage="full",
          bids=[[100, 7]] + [[price, 1] for price in range(99, 90, -1)])
    check(replaced, bids=[[price, 1] for price in range(99, 89, -1)],
          asks=[[price, 1] for price in range(102, 112)])
    check(short, bid_coverage="partial", ask_coverage="full",
          bids=[[price, 1] for price in range(98, 89, -1)])
    check(book([delta, snapshot, remove, sparse])[-1], bid_coverage="missing", bids=[])
