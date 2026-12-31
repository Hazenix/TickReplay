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

        # 第 4 条确认超时。第 7、8 条相隔 60 秒接收，事件时间只推进了 1 毫秒。
        def step(receive, event, update):
            payload = dict(e="depthUpdate", E=event, s="BTCUSDT", U=update, u=update, b=[], a=[])
            return f"{receive}\t1\t1\tdelta\t" + json.dumps(payload, separators=(",", ":"))

        timeout = Path(tmp) / "timeout"
        prefix = seven[:4] + [step(1005, 905, 104), step(1006, 906, 105), step(61000, 60900, 106)]
        options = ("--segment-bytes", "663", "--lag-result", "1", "--wait-ms", "0")
        run("record", timeout, *options, rows=prefix + [step(121000, 60901, 107)])
        assert all((timeout / f"{record}.cp").exists() for record in (7, 8))
        history = run("replay", timeout)
        assert [row["record"] for row in history] == [1, 2, 3, 5, 6, 7, 8]
        assert not history[3]["valid"] and not history[4]["valid"]
        for row in history[-2:]:
            verify(row, valid=True, warming=True, avg_spread_60s=None)
            verify(seek(timeout, row["receive_ms"]), **row)
        _, state, following, _ = run("play", timeout, "--paused", rows=["seek 61000", "step"])
        verify(state, record=7, warming=True, avg_spread_60s=None)
        verify(following, record=8, warming=True, avg_spread_60s=None)

        warmed = Path(tmp) / "warmed"
        run("record", warmed, *options, rows=prefix + [step(121000, 120900, 107)])
        verify(run("replay", warmed)[-1], warming=False, avg_spread_60s=3)
        verify(seek(warmed, 121000), warming=False, avg_spread_60s=3)

        immediate = Path(tmp) / "immediate"
        run("record", immediate, *options, rows=seven[:4] + [step(61000, 60900, 104)])
        first = run("replay", immediate)[-1]
        verify(first, recording_gap_first=4, recording_gap_last=4, warming=True)
        verify(seek(immediate, 61000), checkpoint=5, **first)

        # 超时前、独立检查点本身及其后的重复投递均不能制造盘口差异。
        for target in ("3", "7", "8"):
            experiment = run("fault", timeout, "BTCUSDT", "duplicate", target)
            assert experiment[-1]["first_difference"] is None, experiment[-1]
            initial = next(row for row in experiment if row.get("source_record") == 7)
            for route in ("normal", "fault"):
                verify(initial[route], valid=True, warming=True, avg_spread_60s=None, L=106)
            duplicate = next(row for row in experiment if row["action"] == "duplicate")
            assert duplicate["fault"]["disposition"] == "covered"
        for target in ("5", "7"):
            error = run("fault", timeout, "BTCUSDT", "drop", target, fail=True)
            assert "missing pre-fault context" in error

        # 清单中有检查点编号仍需验证文件。损坏时不能承诺该位置恢复。
        (timeout / "7.cp").write_bytes(b"broken")
        verify(run("inspect", timeout)[0], last_valid=8, recording_gaps=[[4, 4]])
        verify(seek(timeout, 1000), reason="recording_gap", valid=False, next_valid_record=8)
        verify(seek(timeout, 61000), reason="missing_context", valid=False, next_valid_record=8)
        verify(seek(timeout, 121000), valid=True, warming=True, checkpoint=8)
        (timeout / "8.cp").unlink()
        verify(run("inspect", timeout)[0], last_valid=3, recording_gaps=[[4, 4]])
        verify(seek(timeout, 1000), reason="recording_gap", valid=False, next_valid_record=0)
        verify(seek(timeout, 121000), reason="missing_context", valid=False, next_valid_record=0)
