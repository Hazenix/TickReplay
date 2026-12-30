"""核验时读出全部已知价位，常规回放的输出不变。"""
import json
import subprocess
import sys
from bench_live import measure
from test_record import run, Path, TemporaryDirectory
from test_integrity import seven, seven_views, verify

if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        path = Path(directory) / "market"
        ordinary = run("record", path, rows=seven)
        known = run("replay", path, "--known")
        seven_views(known)
        for before, after in zip(ordinary, known):
            assert after.pop("known_bids") == before["bids"]
            assert after.pop("known_asks") == before["asks"]
            assert after == before
        run("replay", path, "--unexpected", fail=True)

    for enabled in (True, False):
        result = measure(sys.argv[1], 100, 1, enabled, enabled)
        if sys.platform == "linux":
            assert result["rss_source"] == "VmHWM" and result["rss_kib"] > 0
        else:
            assert result["rss_source"] == "ru_maxrss"
        assert result["commit"]["n"] == 100
        assert bool(result["render"]["n"]) == enabled
        assert result["persist"]["n"] == (100 if enabled else 0)

    for expected, detail in [({"known_bids":[[100, 7], [99, 9]]}, "known_bids[1]"),
                             ({"nullable":None}, "actual='<missing>'")]:
        try:
            verify(dict(ordinary[1], known_bids=ordinary[1]["bids"]), **expected)
        except AssertionError as error:
            assert "record=2 U=100 u=100" in str(error) and detail in str(error)
        else:
            raise AssertionError(f"undetected difference in {detail}")

    with TemporaryDirectory() as tmp:
        command = [sys.executable, "-B", Path(__file__).with_name("benchmark.py"), sys.argv[1],
                   Path(tmp) / "trial", "--candidate", sys.argv[1], "--count", "125",
                   "--offline-only", "--repeats", "2"]
        records = list(map(json.loads, subprocess.check_output(command).splitlines()))
        assert records[1]["phase"] == "verified" and records[1]["mismatch"] is None
        assert [line["version"] for line in records if line.get("trial")] == [
            "base", "candidate", "candidate", "base"]
