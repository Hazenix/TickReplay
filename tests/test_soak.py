"""从 CLI 和回环 /health 检查长期运行工具，所有输入均为模拟。"""
import json
import subprocess
import sys
import time
from test_dashboard import dashboard, request
from test_record import run, delta, snapshot, remove, Path, TemporaryDirectory


def soak(*args, fail=False):
    script = Path(__file__).resolve().parents[1] / "deploy" / "soak.py"
    result = subprocess.run([sys.executable, script, *args], text=True, capture_output=True, timeout=15)
    assert bool(result.returncode) == fail, (args, result.stderr)
    if result.stdout:
        return json.loads(result.stdout)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        directory = Path(tmp) / "capture"
        rows = [delta, snapshot, remove]
        run("record", directory, rows=rows)
        result, = run("inspect", directory, "--measure", "1", "3")
        usage = result["measurement"]
        assert usage["first"] == 1 and usage["last"] == 3 and usage["source"] == "synthetic"
        sizes = usage["bytes"]
        assert sizes["raw"] == sum(len(row.split("\t", 4)[4]) for row in [delta, remove])
        assert sizes["snapshots"] == len(snapshot.split("\t", 4)[4])
        assert sizes["index"] == (directory / "1.idx").stat().st_size
        assert sizes["checkpoints"] == (directory / "2.cp").stat().st_size > 0
        assert sum(sizes.values()) == sum(entry.stat().st_size for entry in directory.iterdir())
        tail, = run("inspect", directory, "--measure", "3", "3")
        assert tail["measurement"]["bytes"]["snapshots"] == 0
        assert tail["measurement"]["bytes"]["checkpoints"] == 0
        assert tail["measurement"]["bytes"]["index"] == 24
        short, = run("inspect", directory, "--measure", "1", "4")
        assert "measurement" not in short and "measurement_error" in short
        incomplete = Path(tmp) / "incomplete"
        run("record", incomplete, "--omit-market", "3", rows=rows)
        partial, = run("inspect", incomplete, "--measure", "1", "2")
        assert partial["status"] == "partial" and "measurement" not in partial
        (directory / "2.cp").write_bytes(b"bad")
        broken, = run("inspect", directory, "--measure", "1", "3")
        assert "measurement" not in broken and "CRC32C" in broken["measurement_error"]
        assert broken["status"] == "complete"  # 缓存损坏不会污染原始录制核查。

    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        samples = root / "samples.jsonl"
        with dashboard(root) as port:
            deadline = time.monotonic() + 4
            while not all(view["valid"] for view in request(port, "/health")["symbols"]):
                assert time.monotonic() < deadline
                time.sleep(.02)
            options = ("--version", "build-test", "--seconds", "0", "--port", str(port))
            soak("sample", samples, *options)
            soak("sample", samples, *options, fail=True)
            batch = request(port, "/health")["task_id"]
            active = root / "capture" / batch / "BTCUSDT"
            while not (active / "1.progress").is_file():
                assert time.monotonic() < deadline
                time.sleep(.03)
            writing, = run("inspect", active, "--measure", "1", "2")
            assert writing["status"] == "unsealed" and "measurement" not in writing
        meta, point = map(json.loads, samples.read_text().splitlines())
        assert meta["version"] == "build-test" and meta["timezone"] == "UTC"
        assert meta["cpu_count"] and meta["interval_ms"] == 5000
        assert point["utc_ms"] > 0 and len(point["symbols"]) == 3
        assert all(view["source"] == "mock" and "bids" not in view for view in point["symbols"])
        failed = root / "unavailable.jsonl"
        soak("sample", failed, *options)
        assert json.loads(failed.read_text().splitlines()[1])["error"]
        inputs = ("--root", root / "capture", "--exe", sys.argv[1])
        report = soak("report", samples, *inputs)
        assert report["elapsed_ms"] == report["observed_ms"] == 0
        assert report["seven_days"] is None and report["coverage_26h"] == "insufficient"
        for summary in report["symbols"].values():
            assert summary["batches"][0]["inspection"]["status"] == "complete"
        unavailable = soak("report", failed, *inputs)
        assert unavailable["failures"] and unavailable["seven_days"] is None

        def at(second):
            return dict(point, utc_ms=point["utc_ms"] + second * 1000, elapsed_ms=second * 1000)

        interrupted = json.loads(json.dumps(at(5)))
        interrupted["symbols"][0].update(valid=False, recording="interrupted", recording_missing=2,
                                         recording_gap_first=6, recording_gap_last=7, received=7, verified=5)
        resumed = json.loads(json.dumps(at(10)))
        resumed["symbols"][0].update(received=9, verified=8, last_recovery={"total_ms": 4200})
        restart = json.loads(json.dumps(at(25)))
        for lane in restart["symbols"]:
            lane.update(batch="9999", received=1, verified=0)
        track = root / "outage.jsonl"
        track.write_text("".join(json.dumps(row) + "\n" for row in
                                 [meta, at(0), interrupted, resumed, at(20), restart]))
        report = soak("report", track, *inputs)
        lane = report["symbols"]["BTCUSDT"]
        assert lane["invalid_ms"] == lane["interrupted_ms"] == 5000
        assert lane["recoveries"][0]["total_ms"] == 4200
        assert len(lane["batches"]) == 2 and lane["batches"][0]["recording_gaps"] == [[6, 7]]
        assert lane["batches"][1]["unconfirmed_at_sample"] == [1, 1]
        assert report["unknown_ms"] == 15000 and report["failures"]
        assert report["seven_days"] is None

    # 仅推进模拟时间。各标的由 record 独立生成真实封存、索引、检查点和批次号。
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        base = 1760000000000
        minute = 60000
        end = base + 1440 * minute
        meta.update(interval_ms=minute, requested_seconds=86400)
        points = [dict(utc_ms=base + n * minute, elapsed_ms=n * minute, free_bytes=10**9 - n * 100,
                       rss_bytes=123456, cpu_seconds=n / 10, symbols=[]) for n in range(1441)]
        events = []

        def log(utc_ms, **fields):
            line = json.dumps(dict(__REALTIME_TIMESTAMP=str(utc_ms * 1000), MESSAGE=json.dumps(fields)))
            events.append((utc_ms, line + "\n"))

        log(base - 1000, event="preflight")
        for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
            stream = root / "stream"
            rows = []
            connection = 1

            def append(when, row):
                _, _, _, kind, raw = row.replace("BTCUSDT", symbol).split("\t", 4)
                rows.append(f"{when}\t{connection}\t1\t{kind}\t{raw}")

            append(base - 1, delta)
            append(base, snapshot)
            for n, point in enumerate(points):
                now = point["utc_ms"]
                if n == 1380:
                    append(now - 5000, "0\t1\t1\tdisconnect\tplanned_rotation")
                    connection = 2
                    append(now - 4000, "0\t2\t1\tconnect\t{}")
                    append(now - 3000, delta)
                    append(now - 2000, snapshot)
                if n:
                    append(now, delta)
                point["symbols"].append(dict(symbol=symbol, source="synthetic", valid=True, connected=True,
                                             recording="recording", recording_missing=0, market_drops=0,
                                             age_ms=0, gap_count=0, reconnects=connection - 1, market_peak=1,
                                             disk_peak=2, verified=len(rows), received=len(rows)))

            views = run("record", stream, symbol, "--segment-bytes", "65536", rows=rows)
            batch = views[0]["batch"]
            for point in points:
                point["symbols"][-1]["batch"] = batch
            (root / batch).mkdir()
            stream.rename(root / batch / symbol)
            assert len(list((root / batch / symbol).glob("*.bin"))) > 1
            log(base + 1380 * minute - 5000, event="reconnect", reason="planned_rotation",
                symbol=symbol, batch=batch)
            log(base + 1380 * minute - 2000, event="book_ready", symbol=symbol, batch=batch)
        log(end + 1000, event="shutdown")
        journal = root / "journal.jsonl"
        journal.write_text("".join(line for _, line in sorted(events)))
        samples = root / "day.jsonl"
        inputs = ("report", samples, "--exe", sys.argv[1], "--root", root,
                  "--journal", journal, "--system-reserve-bytes", "1073741824")

        def day(rows):
            samples.write_text("".join(json.dumps(row) + "\n" for row in [meta, *rows]))
            return soak(*inputs)

        result = day(points)
        assert result["seven_days"] is None and result["coverage_26h"] == "insufficient"
        usage = result["day"]
        assert result["symbols"]["BTCUSDT"]["batches"][0]["inspection"]["measurement"]["max_depth_interval_ms"] == 60000
        assert usage["duration_ms"] == 86400000 and usage["source"] == "synthetic"
        assert usage["bytes"]["journal_export"] == sum(len(line) for when, line in events if base < when <= end)
        assert usage["bytes"]["index"] == 3 * 1444 * 24
        assert usage["bytes"]["snapshots"] == 3 * len(snapshot.split("\t", 4)[4])
        assert usage["bytes"]["checkpoints"] > 0
        assert usage["bytes"]["manifests"] > 0
        estimate = result["simulation_seven_days"]
        assert estimate["data_bytes"] == 7 * sum(usage["bytes"].values())
        assert estimate["total_bytes"] == estimate["data_bytes"] + (1024 + 3 * 128) * 1024**2
        assert result["filesystem_growth_bytes"] == 144000
        btc = result["symbols"]["BTCUSDT"]["batches"][0]
        assert btc["inspection"]["batch_file_bytes"] == sum(
            entry.stat().st_size for entry in (root / btc["batch"] / "BTCUSDT").iterdir())
        assert btc["inspection"]["batch_file_bytes"] > sum(btc["inspection"]["measurement"]["bytes"].values())
        assert result["symbols"]["BTCUSDT"]["received_delta"] == 1444
        assert result["symbols"]["BTCUSDT"]["batches"][0]["inspection"]["measurement"]["planned_rotations"] == 1
        # 采样有缺陷时从恢复后重新找连续窗口。推进 26 小时仍只给模拟标签。
        startup = [dict(points[0], utc_ms=base + n * minute, elapsed_ms=n * minute,
                        symbols=[dict(lane, valid=False) for lane in points[0]["symbols"]])
                   for n in range(-120, 0)]
        extended = day([dict(point, elapsed_ms=point["elapsed_ms"] + 120 * minute)
                        for point in startup + points])
        assert extended["day"]["start_ms"] == base and extended["coverage_26h"] == "simulation_only"
        assert extended["symbols"]["BTCUSDT"]["invalid_ms"] == 120 * minute
        assert extended["seven_days"] is None

        current = journal.read_text()
        journal.write_text("".join(line for when, line in events if when < base or when > end))
        assert day(points)["simulation_seven_days"] is None
        journal.write_text(current)
        assert day(points[:-1])["simulation_seven_days"] is None
        assert day(points[:100] + points[101:])["simulation_seven_days"] is None
        points[100]["symbols"][2]["recording"] = "interrupted"
        assert day(points)["simulation_seven_days"] is None
        points[100]["symbols"][2]["recording"] = "recording"
        points[100]["symbols"][1]["connected"] = False
        assert day(points)["simulation_seven_days"] is None
        points[100]["symbols"][1]["connected"] = True
        points[100]["symbols"][1]["age_ms"] = None
        assert day(points)["simulation_seven_days"] is None
        points[100]["symbols"][1]["age_ms"] = 0
        points[100]["symbols"][1]["batch"] = "9999"
        assert day(points)["simulation_seven_days"] is None

        points[100]["symbols"][1]["batch"] = points[0]["symbols"][1]["batch"]
        stream = root / points[0]["symbols"][1]["batch"] / "ETHUSDT"
        next(stream.glob("*.idx")).write_bytes(b"invalid")
        damaged = day(points)
        assert damaged["simulation_seven_days"] is None and "ETHUSDT" in damaged["estimate_blocker"]
