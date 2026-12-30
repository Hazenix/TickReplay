"""按实收时间比较不同播放方式的可观察结果。"""
import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from test_record import run
from test_recovery import seven
from test_book import check

rows = seven + ["1004\t1\t2\tdisconnect\tpeer closed", "1005\t2\t1\tconnect\t{}",
                *[str(1006 + i) + "\t2\t1\t" + row.split("\t", 3)[3] for i, row in enumerate(seven[:2])]]


def compare(event, expected):
    check(event, **{key: value for key, value in expected.items() if key != "raw"},
          kind="event", virtual_ms=expected["receive_ms"])
    assert "raw" not in event


with TemporaryDirectory() as tmp:
    path = Path(tmp) / "recorded"
    expected = run("record", path, rows=rows)
    for speed in ("full", "1", "2", "0.5"):
        output = run("play", path, "--speed", speed)
        assert output[-1]["state"] == "done"
        assert len({item["task_id"] for item in output}) == 1
        events = [item for item in output if item["kind"] == "event"]
        assert len(events) == len(rows)
        for view, original in zip(events, expected):
            compare(view, original)

    output = run("play", path, "--from", "1001", "--to", "1003", "--speed", "full")
    assert [item["record"] for item in output if item["kind"] == "event"] == [5, 6, 7]
    compare(next(item for item in output if item["kind"] == "event"), expected[4])
    limited = Path(tmp) / "partial"
    run("record", limited, "--omit-market", "3", rows=rows)
    output = run("play", limited)
    assert [item["record"] for item in output if item["kind"] == "event"] == [1, 2]
    for args in (("--from", "3", "--to", "1"), ("--speed", "0"), ("--speed", "nan"), (path,)):
        run("play", path, *args, fail=True)

    def control(process, command=None):
        if command:
            process.stdin.write(command + "\n")
            process.stdin.flush()
        line = process.stdout.readline()
        assert line, command
        return json.loads(line)

    def paused():
        return subprocess.Popen([sys.argv[1], "play", path, "--paused"], text=True,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def files():
        return {file.name: file.read_bytes() for file in path.iterdir()}

    before = files()
    with paused() as one, paused() as two:
        start = control(one)
        assert start["state"] == "paused" and start["record"] == 0
        assert control(two)["task_id"] != start["task_id"]
        compare(control(one, "step"), expected[0])
        assert control(one, "stop")["state"] == "stopped"
        assert one.wait(timeout=2) == 0
        for original in expected[:5]:
            event = control(two, "step")
            compare(event, original)
            assert event["state"] == "paused"
            assert control(two, "status")["virtual_ms"] == event["virtual_ms"]
        assert control(two, "speed full")["speed"] == "full"
        assert control(two, "resume")["state"] == "running"
        for original in expected[5:]:
            compare(control(two), original)
        assert control(two)["state"] == "done"
        assert two.wait(timeout=2) == 0
    assert files() == before
    slow = Path(tmp) / "slow"
    run("record", slow, rows=[seven[0], seven[1].replace("1000\t", "901000\t")])
    with subprocess.Popen([sys.argv[1], "play", slow], text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
        assert control(process)["record"] == 1
        paused_at = control(process, "pause")
        assert paused_at["state"] == "paused" and paused_at["virtual_ms"] == 1000
        assert control(process, "status") == paused_at
        assert control(process, "step")["record"] == 2
        assert process.wait(timeout=2) == 0

    from test_fault import stream
    spaced = Path(tmp) / "spaced"
    expected = run("record", spaced, "ETHUSDT", "--segment-bytes", "1", rows=stream("ETHUSDT"))
    paused_range = ("play", spaced, "--paused", "--from", "1004", "--to", "1040")
    initial, position, status, following, stopped = run(*paused_range, rows=["seek 1005", "status", "step", "stop"])
    check(position, state="paused", record=2, receive_ms=1000, virtual_ms=1005)
    check(status, virtual_ms=1005)
    compare(following, expected[2])
    initial, position, following, stopped = run("play", spaced, "--paused", rows=["seek 999", "step", "stop"])
    check(position, state="paused", record=0, valid=False, reason="before_start", virtual_ms=999)
    assert "receive_ms" not in position
    compare(following, expected[0])

    # 第二条已生成有效检查点。在它之前的损坏帧仅从头读取时会触及。
    raw = spaced / "1.bin"
    frame = bytearray(raw.read_bytes())
    frame[-1] ^= 1
    raw.write_bytes(frame)
    assert "CRC32C" in run("play", spaced, "--speed", "full", fail=True)
    initial, following, position, next_step, stopped = run(*paused_range, rows=["step", "seek 1015", "step", "stop"])
    compare(following, expected[2])
    check(position, virtual_ms=1015, receive_ms=1010, checkpoint=2, record=3)
    compare(next_step, expected[3])
