"""故障只作用于所选标的已经封存的应用消息。"""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from test_book import delta, snapshot, check
from test_record import run


def stream(symbol):
    rows = [delta, snapshot]
    for i in range(7):
        update = {"e": "depthUpdate", "s": symbol, "E": 1000 + i * 10,
                  "U": 102 + i, "u": 102 + i, "b": [["100", str(10 + i)]], "a": []}
        rows.append(f"{1010 + i * 10}\t1\t1\tdelta\t" + json.dumps(update))
    return [row.replace("BTCUSDT", symbol) for row in rows]


def experiment(path, action, record=3, *args):
    return run("fault", path, "ETHUSDT", action, str(record), *args)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
            run("record", root / symbol, symbol, rows=stream(symbol))
        path = root / "ETHUSDT"
        before = {file: file.read_bytes() for file in root.glob("*/*")}
        dropped = experiment(path, "drop")
        assert dropped[-1]["injected_loss"] == 3 and dropped[-1]["receiver_gap_record"] == 4
        assert dropped[2]["delivery"] is None and dropped[2]["action"] == "drop"
        check(dropped[2]["fault"], valid=True, L=101, record=2)
        check(dropped[3]["fault"], valid=False, disposition="gap", L=101, record=3)
        check(dropped[3]["normal"], valid=True, L=103, record=4)
        assert dropped[3]["fault"]["gaps"][0]["first"] == 102
        assert all(row["symbol"] == "ETHUSDT" for row in dropped)
        assert "BTCUSDT" not in str(dropped) and "SOLUSDT" not in str(dropped)
        assert {file: file.read_bytes() for file in root.glob("*/*")} == before

        duplicate = experiment(path, "duplicate")
        assert [row["source_record"] for row in duplicate[:5]] == [1, 2, 3, 3, 4]
        check(duplicate[2]["fault"], L=102, version=2, record=3)
        check(duplicate[3]["fault"], L=102, version=2, record=4, disposition="covered")
        assert duplicate[-1]["injected_loss"] is None
        assert duplicate[-1]["receiver_gap_record"] is None

        for action, args in (("delay", ("--delay-ms", "15")), ("reorder", ())):
            output = experiment(path, action, 3, *args)
            delivered = [row for row in output[:-1] if row["delivery"]]
            assert [row["source_record"] for row in delivered] == [1, 2, 4, 3, 5, 6, 7, 8, 9]
            assert [row["delivery"] for row in delivered] == list(range(1, 10))
            assert delivered[3]["virtual_ms"] == (1025 if action == "delay" else 1020)
            assert delivered[3]["source_receive_ms"] == 1010
            check(delivered[2]["fault"], valid=False, disposition="gap", record=3)
            check(delivered[3]["fault"], valid=False, disposition="stale", record=4)
            assert output[-1]["receiver_gap_record"] == 4

        seeded = experiment(path, "delay", 3, "--seed", "712")
        assert seeded == experiment(path, "delay", 3, "--seed", "712")
        assert seeded[-1]["seed"] == 712 and seeded[-1]["delay_ms"] > 0
        tail = experiment(path, "drop", 9)
        assert tail[-1]["injected_loss"] == 9 and tail[-1]["receiver_gap_record"] is None
        assert tail[-1]["receiver_observation"] == "unknown"
        check(tail[-2]["fault"], L=107, valid=True, gap_count=0)

        ranged = experiment(path, "drop", 4, "--from", "1020", "--to", "1030")
        assert [row["source_record"] for row in ranged[:-1]] == [4, 5]
        check(ranged[0]["fault"], valid=True, L=102)
        assert ranged[-1]["receiver_gap_record"] == 5
        for args in (("drop", "2"), ("drop", "10"), ("drop", "0"), ("drop", "3", "--to", "1009"),
                     ("drop", "4", "--from", "1040"), ("reorder", "9"), ("live", "3")):
            run("fault", path, "ETHUSDT", *args, fail=True)
        for symbol in ("BTCUSDT", "BTCUSDT,ETHUSDT"):
            run("fault", path, symbol, "drop", "3", fail=True)
        for label, inputs in (("snapshots", [snapshot]), ("invalid", ["1000\t1\t1\tdelta\tinvalid"])):
            run("record", root / label, rows=inputs)
            run("fault", root / label, "BTCUSDT", "drop", "1", fail=True)
        limited = root / "limited"
        run("record", limited, "--omit-disk", "3", rows=stream("BTCUSDT"))
        run("fault", limited, "BTCUSDT", "drop", "3", fail=True)
        assert {file: file.read_bytes() for file in before} == before
