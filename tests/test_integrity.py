"""独立验收七条原始输入、未知范围与损坏定位。"""
import shutil
import struct
from test_record import run, Path, TemporaryDirectory
from test_recovery import seven


def verify(view, **expected):
    for key, value in expected.items():
        if key not in view or view[key] != value:
            actual = view.get(key, "<missing>")
            if isinstance(value, list) and isinstance(actual, list) and len(value) == len(actual):
                i = next(i for i, pair in enumerate(zip(value, actual)) if pair[0] != pair[1])
                key, value, actual = f"{key}[{i}]", value[i], actual[i]
            raise AssertionError(f"{view.get('symbol')} batch={view.get('batch')} record={view.get('record')} "
                                 f"U={view.get('U')} u={view.get('u')} field={key} "
                                 f"expected={value!r} actual={actual!r}")


def seven_views(views):
    assert len(views) == len(seven)
    for i, (view, row, ids) in enumerate(zip(views, seven, [
            (98, 101), (100, 100), (98, 101), (101, 103), (106, 107), (108, 111), (110, 110)]), 1):
        receive, connection, sync, kind, raw = row.split("\t", 4)
        verify(view, record=i, U=ids[0], u=ids[1], receive_ms=int(receive), connection=int(connection),
               round=int(sync), type=kind, raw=raw, symbol="BTCUSDT", batch=views[0]["batch"])
    for view, (valid, version, last, bids) in zip(views, [
        (False, 0, 0, []), (True, 1, 101, [[100, 7], [99, 4]]), (True, 1, 101, [[100, 7], [99, 4]]),
        (True, 2, 103, [[99, 4]]), (False, 2, 103, []), (False, 2, 103, []),
        (True, 3, 111, [[99, 6]]),
    ]):
        verify(view, valid=valid, version=version, L=last, bids=bids, asks=[[102, 3]] if valid else [])
    gap = dict(first=104, last=105, record=5, receive_ms=1001, last_trusted_record=4, L=103)
    verify(views[4], gaps=[dict(gap, recovered_record=0)])
    verify(views[6], gaps=[dict(gap, recovered_record=7)])


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        source = Path(tmp) / "original"
        first = run("record", source, rows=seven)
        second = run("replay", source)
        seven_views(first)
        seven_views(second)
        assert first == second
        try:
            verify(first[3], L=102)
        except AssertionError as exc:
            assert str(exc) == (f"BTCUSDT batch={first[0]['batch']} record=4 U=101 u=103 "
                                "field=L expected=102 actual=103")
        else:
            raise AssertionError("failed to report incorrect L")

        segment = (source / "1.bin").read_bytes()
        index = (source / "1.idx").read_bytes()
        offsets = [offset for _, _, offset in struct.iter_unpack("<qqq", index)]
        crc_offset = offsets[3] - 1
        for name, bad, damaged, error in [
            ("truncated", 7, segment[:(len(segment) + offsets[6]) // 2], "truncated frame"),
            ("crc", 3, segment[:crc_offset] + bytes([segment[crc_offset] ^ 1]) + segment[crc_offset+1:],
             "CRC32C mismatch"),
            ("length", 2, segment[:offsets[1]] + b"\xff"*4 + segment[offsets[1]+4:], "frame too large"),
            ("version", 1, b"TR02" + segment[4:], "unsupported recording version"),
        ]:
            path = Path(tmp) / name
            shutil.copytree(source, path)
            (path / "1.bin").write_bytes(damaged)
            report, = run("inspect", path)
            assert report["first_bad"] == bad and report["verified"] == bad - 1, report
            assert report["unknown"] == [bad, 7] and error in report["error"], report
            assert error in run("replay", path, fail=True)
            assert (path / "1.bin").read_bytes() == damaged
            run("reindex", path, fail=True)
            assert (path / "1.idx").read_bytes() == index

        for failure in ("missing", "broken"):
            path = Path(tmp) / failure
            shutil.copytree(source, path)
            table = path / "1.idx"
            if failure == "missing":
                table.unlink()
            else:
                table.write_bytes(index[:16] + b"\x01" + index[17:])
            assert "bad index" in run("replay", path, fail=True)
            run("reindex", path)
            assert table.read_bytes() == index
            assert run("replay", path) == first
            assert (path / "1.bin").read_bytes() == segment

        import subprocess
        import sys
        import time
        crash = Path(tmp) / "crash"
        with subprocess.Popen([sys.argv[1], "record", crash, "--omit-market", "3"],
                              text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            process.stdin.write("\n".join(seven) + "\n")
            process.stdin.flush()
            for row in seven:
                assert process.stdout.readline()
            deadline = time.monotonic() + 4
            while not (crash / "1.progress").exists() and time.monotonic() < deadline:
                time.sleep(.02)
            process.kill()
            process.wait(timeout=4)
        report, = run("inspect", crash)
        assert report["status"] == "unsealed" and report["verified"] == 2, report
        assert report["unknown"] == [3, None] and report["last_valid"] == 2, report
        assert not report["replayable"] and report["available_to"] is None, report
        assert "missing sealed manifest" in run("replay", crash, fail=True)
        run("reindex", crash, fail=True)
        # 还原时错把进度文件放到清单路径，CRC 仍然正确，也不能开放未封存的记录。
        (crash / "1.json").write_bytes((crash / "1.progress").read_bytes())
        incorrect, = run("inspect", crash)
        assert incorrect["status"] == "damaged" and not incorrect["replayable"], incorrect
        for command in [("seek", crash, "1000"), ("replay", crash), ("reindex", crash)]:
            assert "invalid sealed manifest" in run(*command, fail=True)
        stale = Path(tmp) / "stale"
        run("record", stale, rows=seven[:1])
        assert not run("inspect", stale)[0]["replayable"]
