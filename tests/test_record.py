"""从两个独立进程核对封存前后的原始消息和逐批盘口。"""
import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from test_book import delta, snapshot, remove, check


def run(*args, rows=(), fail=False):
    result = subprocess.run([sys.argv[1], *args], input="".join(row + "\n" for row in rows),
                            text=True, capture_output=True, timeout=15)
    assert bool(result.returncode) == fail, (args, result.stderr)
    if fail:
        return result.stderr
    return [json.loads(line) for line in result.stdout.splitlines()]


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "run"
        spaced = delta.replace('{"e"', '  {\t"e"') + "  "
        rows = [spaced, snapshot, spaced, remove, "1005\t1\t1\tdelta\t{",
                "1006\t1\t2\tdisconnect\tpeer closed"]
        first = run("record", path, rows=rows)
        replay = run("replay", path)
        assert len(first) == len(replay) == len(rows)
        for views in [first, replay]:
            for i, (row, view) in enumerate(zip(rows, views), 1):
                receive, connection, sync, kind, raw = row.split("\t", 4)
                check(view, record=i, receive_ms=int(receive), connection=int(connection),
                      round=int(sync), type=kind, raw=raw, source="synthetic",
                      tick="1", step="1", batch=first[0]["batch"])
                assert view["batch"] and view["mono_ms"] >= 0
            check(views[0], version=0, valid=False)
            check(views[1], L=101, version=1, bids=[[100, 7], [99, 4]])
            check(views[2], L=101, version=1, bids=[[100, 7], [99, 4]])
            check(views[3], L=103, version=2, bids=[[99, 4]])
            check(views[4], valid=False)
        assert first == replay
        run("record", path, rows=rows, fail=True)
        assert run("replay", path) == first

        for side in ("market", "disk"):
            delayed = Path(tmp) / side
            inputs = [delta, snapshot] + [delta + " " * i for i in range(1024)]
            views = run("record", delayed, "--lag-" + side, "32", rows=inputs)
            assert views == run("replay", delayed)
            assert [v["raw"] for v in views] == [row.split("\t", 4)[4] for row in inputs]
            for view in views[1:]:
                check(view, L=101, version=1, bids=[[100, 7], [99, 4]])
        with subprocess.Popen([sys.argv[1], "record", Path(tmp) / "busy"], text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            process.stdin.write(delta + "\n")
            process.stdin.flush()
            assert process.stdout.readline()
            assert "missing sealed manifest" in run("replay", Path(tmp) / "busy", fail=True)
            process.communicate(timeout=5)
