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

        # 第 5 条已接收但未开放时，不能把第 4 条的报价沿用到第 5 条。
        open_tail = Path(tmp) / "open"
        with subprocess.Popen([sys.argv[1], "record", open_tail, "--segment-bytes", "620"],
                              text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            feed(seven[:5])
            wait_for(open_tail / "1.json")
            assert manifest(open_tail)["last"] == 4 and not (open_tail / "5.json").exists()
            report, = run("inspect", open_tail)
            assert report["status"] == "unsealed" and report["available_to"] == 4, report
            previous, = run("seek", open_tail, "1000")
            assert previous["record"] == 4 and previous["valid"]
            pending, = run("seek", open_tail, "1001")
            assert not pending["valid"] and pending["reason"] == "unknown_tail", pending
            assert pending["last_verified"] == 4 and pending["unknown"] == [5, None]
            assert not pending["bids"] and not pending["asks"]
            # 活动段的索引没有封存校验和。不能因一个时间位翻转而误用上一段报价。
            index = open_tail / "5.idx"
            original_index = index.read_bytes()
            try:
                index.write_bytes(bytes([original_index[0] ^ 2]) + original_index[1:])
                changed, = run("seek", open_tail, "1001")
                assert not changed["valid"] and changed["reason"] == "unknown_tail", changed
            finally:
                index.write_bytes(original_index)
            wait_for(open_tail / "5.progress")
            report, = run("inspect", open_tail)
            assert report["replayable"] and report["verified"] == 5 and report["available_to"] == 4
            assert run("seek", open_tail, "1002")[0]["reason"] == "unknown_tail"
            process.communicate(timeout=3)
        sealed, = run("seek", open_tail, "1001")
        assert sealed["record"] == 5 and not sealed["valid"] and sealed["gap_interval"] == [104, 105]

        # 第 4 条处理确认迟到，第一段超时后不会重新开放。第二段内重新同步。
        recovered = Path(tmp) / "recovered"
        update = '1004\t1\t2\tdelta\t{"e":"depthUpdate","E":904,"s":"BTCUSDT","U":112,"u":112,"b":[["99","7"]],"a":[]}'
        original = run("record", recovered, "--segment-bytes", "663", "--lag-result", "1",
                       "--wait-ms", "0", rows=seven + [update])
        assert manifest(recovered)["unknown"] == [4, 4]
        assert manifest(recovered, 5)["verified"] == 8 and (recovered / "7.cp").exists()
        replayed = run("replay", recovered)
        assert [row["record"] for row in replayed] == [1, 2, 3, 5, 6, 7, 8]
        assert replayed[3]["recording_gap_first"] == replayed[3]["recording_gap_last"] == 4
        assert not replayed[3]["valid"] and not replayed[4]["valid"]
        assert replayed[-2:] == original[-2:]
        report, = run("inspect", recovered)
        assert report["recording_gaps"] == [[4, 4]] and report["available_to"] == 8
        gap, = run("seek", recovered, "1000")
        assert gap["reason"] == "recording_gap" and gap["unknown"] == [4, 4]
        assert not gap["valid"] and gap["last_verified"] == 3 and gap["next_valid_record"] == 7
        assert not run("seek", recovered, "1002")[0]["valid"]
        latest, = run("seek", recovered, "1004")
        assert latest["checkpoint"] == 7 and latest["L"] == 112 and latest["valid"]
        events = run("play", recovered, "--paused", rows=["seek 1000", "step", "step", "step", "step"])
        assert [row["record"] for row in events if row["kind"] == "event"] == [3, 5, 6, 7, 8]
        assert events[-2]["L"] == 112 and events[-2]["version"] == original[-1]["version"]
        fault = run("fault", recovered, "BTCUSDT", "duplicate", "8")
        assert fault[-1]["first_difference"] is None
        assert fault[-2]["normal"]["version"] == fault[-2]["fault"]["version"] == original[-1]["version"]

        # 截断未确认的第四条，索引重建只读取开放前缀，不依赖残缺的尾帧。
        segment, index = recovered / "1.bin", recovered / "1.idx"
        prefix = index.read_bytes()[:3 * 24]
        segment.write_bytes(segment.read_bytes()[:-1])
        index.unlink()
        run("reindex", recovered)
        assert index.read_bytes() == prefix and run("replay", recovered) == replayed

        # 连续两段均未开放，第三段的独立同步也不能被第一段挡住。
        multiple = Path(tmp) / "multiple"
        connected = [row.replace("1000\t1", "1005\t2") for row in seven[:2]]
        original = run("record", multiple, "--segment-bytes", "620", "--lag-result", "4",
                       "--wait-ms", "0", rows=seven + [update] + connected)
        replayed = run("replay", multiple)
        assert [row["record"] for row in replayed] == [9, 10] and replayed[-1] == original[-1]
        assert run("inspect", multiple)[0]["recording_gaps"] == [[1, 8]]
        assert run("seek", multiple, "1003")[0]["unknown"] == [1, 8]
        assert run("seek", multiple, "1005")[0]["checkpoint"] == 10
