"""检查导出可逐条追溯，不含原始载荷或伪造的事件。"""
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from test_features import start, update
from test_record import run
from test_seek import seek


def exported(output, *args):
    run("export", output, *args)
    with output.open(newline="") as file:
        return list(csv.DictReader(file))


with TemporaryDirectory() as tmp:
    root = Path(tmp)
    path = root / "book"
    rows = start + [update(60_002, 102, 102, 20_000, asks=[["101", "0"], ["102", "0"], ["103", "0"]]),
                    update(60_003, 103, 103, 60_000), update(60_004, 104, 104, 65_000),
                    update(60_005, 107, 108, 70_000)]
    original = run("record", path, rows=rows)
    before = {file.name: file.read_bytes() for file in path.iterdir()}
    output = root / "research.csv"
    data = exported(output, "replay", path, "BTCUSDT", "--from", "2", "--to", "60005")
    assert [row["source_record"] for row in data] == ["2", "3", "4", "5", "6"]
    first = data[0]
    assert first["batch"] == original[0]["batch"] and first["symbol"] == "BTCUSDT"
    assert first["source"] == "synthetic" and first["path"] == "replay" and first["simulated"] == "false"
    assert first["warming"] == "true" and first["avg_spread_60s"] == ""
    assert json.loads(first["feature_reasons"]) == {"avg_spread_60s": "warming"}
    assert first["bid_price_1"] == "100" and first["ask_qty_5"] == "1"
    assert first["bid_price_10"] == first["ask_qty_10"] == "" and "raw" not in first
    assert float(first["mid_price"]) == 100.5 and float(first["imbalance5"]) == .5
    checkpoint = seek(path, 60_003)
    assert checkpoint["checkpoint"] == 3 and float(data[2]["avg_spread_60s"]) == 3
    for key in ("receive_ms", "event_ms", "U", "u", "L", "round", "spread", "feature_version", "avg_spread_60s"):
        assert float(data[2][key]) == checkpoint[key] == original[3][key], (key, data[2][key])
    gap = data[-1]
    assert gap["valid"] == "false" and gap["reason"] == "gap" and gap["spread"] == ""
    assert gap["gap_first"] == "105" and gap["gap_last"] == "106" and gap["gap_open"] == "true"
    assert {file.name: file.read_bytes() for file in path.iterdir()} == before

    from test_fault import stream
    dataset = root / "simulation"
    run("record", dataset, "ETHUSDT", rows=stream("ETHUSDT"))
    compare = exported(root / "fault.csv", "fault", dataset, "ETHUSDT", "drop", "3",
                       "--recovery", "simulated")
    normal = [row for row in compare if row["path"] == "normal"]
    simulated = [row for row in compare if row["path"] == "fault"]
    assert len(normal) == len(simulated) == 9
    assert [int(row["source_record"]) for row in normal] == list(range(1, 10))
    assert all(row["simulated"] == "false" for row in normal)
    assert normal[2]["injected_loss"] == "true" and normal[2]["source_record"] == "3"
    assert all(row["source_record"] != "3" and row["simulated"] == "true" for row in simulated)
    assert [int(row["delivery"]) for row in simulated] == list(range(1, 10))
    recovery, = [row for row in simulated if row["action"] == "simulated_snapshot"]
    assert recovery["source_record"] == "5" and recovery["snapshot_origin"] == "normal"
    assert recovery["u"] == "104" and recovery["event_ms"] == ""
    assert simulated[2]["gap_first"] == "102" and simulated[2]["gap_open"] == "true"
    assert simulated[-1]["gap_open"] == "false" and simulated[-1]["warming"] == "true"
    delayed = exported(root / "delay.csv", "fault", dataset, "ETHUSDT", "delay", "3", "--delay-ms", "15")
    late, = [row for row in delayed if row["action"] == "delay" and row["path"] == "fault"]
    assert late["source_receive_ms"] == "1010" and late["virtual_ms"] == late["receive_ms"] == "1025"
    assert late["source_record"] == "3" and late["delivery"] == "4"
    assert late["event_ms"] == "1000" and late["U"] == late["u"] == "102"

    previous = output.read_bytes()
    run("export", output, "replay", path, "BTCUSDT", fail=True)
    assert output.read_bytes() == previous
    symlink = root / "via-link"
    symlink.symlink_to(path, target_is_directory=True)
    for dest in (path / "bad.csv", symlink / "bad.csv"):
        run("export", dest, "replay", path, "BTCUSDT", fail=True)
        assert not dest.exists()
    for selection in (("ETHUSDT",), ("BTCUSDT,ETHUSDT",), ("BTCUSDT", "--from", "100000")):
        run("export", root / "bad.csv", "replay", path, *selection, fail=True)
        assert not (root / "bad.csv").exists()
    assert {file.name: file.read_bytes() for file in path.iterdir()} == before

    partial = root / "partial"
    run("record", partial, "--omit-market", "3", rows=rows)
    prefix = exported(root / "partial.csv", "replay", partial, "BTCUSDT")
    assert [row["record"] for row in prefix] == ["1", "2"]
    run("export", root / "missing.csv", "replay", partial, "BTCUSDT", "--from", "60002", fail=True)
    assert not (root / "missing.csv").exists()
    assert not list(root.glob(".export.*"))
    errors = root / "errors"
    run("record", errors, rows=start + ['3\t1\t1\tdisconnect\t=HYPERLINK("example","error")'])
    escaped = exported(root / "safe.csv", "replay", errors, "BTCUSDT")
    assert escaped[-1]["reason"] == """'=HYPERLINK("example","error")"""

    combined = root / "combined"
    run("record", combined, "ETHUSDT,BTCUSDT", rows=start)
    run("export", root / "both.csv", "replay", combined, "ETHUSDT,BTCUSDT", fail=True)
    assert escaped[-1]["U"] == escaped[-1]["u"] == escaped[-1]["event_ms"] == ""
