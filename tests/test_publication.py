"""双路确认只能开放连续前缀，分段等待不能挡住新记录。"""
from test_record import run, Path, TemporaryDirectory, json
from test_recovery import seven


def manifest(path, first=1):
    return json.loads((path / f"{first}.json").read_text())


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        for side in ("market", "disk"):
            path = Path(tmp) / side
            views = run("record", path, "--omit-" + side, "3", "--wait-ms", "10", rows=seven)
            assert len(views) == 7 and views[6]["L"] == 111
            report = manifest(path)
            assert report["status"] == "partial" and report["unknown"] == [3, 7], report
            assert (report["durable"], report["processed"]) == ((7, 2) if side == "market" else (2, 7))
            assert run("replay", path) == views[:2]
            good = Path(tmp) / ("good-" + side)
            views = run("record", good, "--lag-" + side, "5", "--segment-bytes", "1", rows=seven)
            assert run("replay", good) == views
            for n in range(1, 8):
                report = manifest(good, n)
                assert report["first"] == report["verified"] == report["last"] == n
                assert report["status"] == "complete"

        import subprocess
        import sys
        import time

        def wait_for(path):
            end = time.monotonic() + 3
            while not path.exists() and time.monotonic() < end:
                time.sleep(.02)
            assert path.exists(), path

        overflow = Path(tmp) / "overflow"
        views = run("record", overflow, "--lag-result", "4", "--result-limit", "2", rows=seven)
        assert len(views) == 7 and run("replay", overflow) == views[:2]
        timed = Path(tmp) / "timer"
        with subprocess.Popen([sys.argv[1], "record", timed, "--segment-ms", "100",
                               "--wait-ms", "500", "--omit-market", "3"],
                              text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            def feed(rows):
                process.stdin.write("".join(row + "\n" for row in rows))
                process.stdin.flush()
                for row in rows:
                    assert process.stdout.readline()
            feed(seven[:3])
            wait_for(timed / "1.progress")
            assert json.loads((timed / "1.progress").read_text())["status"] == "waiting"
            feed(seven[3:])
            assert (timed / "4.bin").exists() and not (timed / "1.json").exists()
            wait_for(timed / "1.json")
            assert manifest(timed)["unknown"] == [3, 3]
            assert len(run("replay", timed)) == 2
            process.communicate(timeout=3)
        assert len(run("replay", timed)) == 2
