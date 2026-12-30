"""接收时间定位必须与相同记录的顺序计算一致，失效期间只显示缺口边界。"""
from test_record import run, Path, TemporaryDirectory
from test_recovery import seven
from test_integrity import verify


def seek(path, ms):
    view, = run("seek", path, str(ms))
    return view


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "timed"
        rows = [row.replace("1000", str(997 + min(i, 2)), 1) for i, row in enumerate(seven)]
        views = run("record", path, "--segment-bytes", "1", rows=rows)
        verify(seek(path, 997), valid=False, reason="missing_context", checkpoint=0)
        for ms, record, checkpoint in [(998, 2, 2), (999, 4, 2), (1000, 4, 2), (1003, 7, 7)]:
            result = seek(path, ms)
            verify(result, checkpoint=checkpoint, **views[record - 1])
        verify(seek(path, 999), known_bids=[[99, 4]], known_asks=[[102, 3]], bid_floor=99, ask_ceiling=102)
        for ms in (1001, 1002):
            view = seek(path, ms)
            verify(view, valid=False, bids=[], asks=[], last_trusted_record=4, next_valid_record=7,
                   gap_interval=[104, 105])
            assert view["gaps"][0]["recovered_record"] == 0
            assert view["L"] == 103
        assert seek(path, 996)["reason"] == "before_start"

        (path / "7.cp").write_text('{"format":99}')
        verify(seek(path, 1003), checkpoint=2, **views[6])
        (path / "2.cp").unlink()
        verify(seek(path, 1003), checkpoint=0, **views[6])

        conflict = Path(tmp) / "duplicate"
        duplicate = rows[0].replace("997", "1000", 1).replace('"7"', '"8"')
        late = run("record", conflict, rows=rows[:2] + [duplicate])
        verify(seek(conflict, 1000), checkpoint=2, **late[-1])
        assert late[-1]["disposition"] == "conflict"
        for side in ("market", "disk"):
            partial = Path(tmp) / side
            run("record", partial, "--omit-" + side, "3", rows=rows)
            verify(seek(partial, 998), L=101, valid=True, checkpoint=2)
            verify(seek(partial, 1003), reason="unknown_tail", unknown=[3, 7],
                   last_verified=2, valid=False, bids=[], asks=[])
            assert not (partial / "7.cp").exists()

        import json
        deep = Path(tmp) / "deep"
        initial = '998\t1\t1\tsnapshot\t' + json.dumps({
            "lastUpdateId": 100, "bids": [[str(p), "1"] for p in range(85, 101)],
            "asks": [[str(p), "1"] for p in range(102, 118)]})
        reconnect = ["1000\t1\t1\tdisconnect\ttimeout", "1001\t2\t1\tconnect\t{}",
                     rows[0].replace("997\t1", "1002\t2"), rows[1].replace("998\t1", "1003\t2")]
        hand = run("record", deep, rows=[rows[0], initial, rows[3]] + reconnect)
        verify(seek(deep, 999), known_bids=[[p, 1] for p in range(99, 84, -1)],
               known_asks=[[p, 1] for p in range(102, 118)], checkpoint=2, **hand[2])
        verify(seek(deep, 1001), checkpoint=2, **hand[4])
        verify(seek(deep, 1003), checkpoint=7, **hand[6])
