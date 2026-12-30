"""合成基准。逐批核验通过后再全速运行，保留逐次数据和原始时延样本。"""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from tempfile import TemporaryDirectory

from bench_live import measure
from test_integrity import seven, seven_views, verify
from test_reference import synthetic, line, reference


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def prepare(binary, root, count):
    sample, tsv = root / "sample", root / "input.tsv"
    updates, last = 0, 100
    with tsv.open("x" if not sample.exists() else "r") as source:
        for i, event in enumerate(synthetic(count)):
            raw = line(i, event) + "\n"
            if source.writable():
                source.write(raw)
            else:
                assert source.readline() == raw, f"input.tsv record={i+1}"
            if i != 1 and event["u"] > last:
                assert event["U"] <= last+1 <= event["u"]
                last = event["u"]
                updates += len(event["a"])+len(event["b"])
        if source.readable():
            assert not source.readline(), "unexpected extra record"
    if not sample.exists():
        with tsv.open("rb") as source:
            subprocess.run([binary, "record", sample], stdin=source, stdout=subprocess.DEVNULL, check=True)
    info = json.loads(subprocess.check_output([binary, "inspect", sample]))
    assert info["status"] == "complete" and info["verified"] == i+1 and not info["recording_gaps"], info
    return dict(records=i+1, publications=count+1, updates=updates, input_hash=sha256(tsv))


def compare(binaries, sample, count):
    with ExitStack() as session:
        children = [session.enter_context(subprocess.Popen([binary, "replay", sample, "--known"],
                                                          stdout=subprocess.PIPE)) for binary in binaries]
        for expected in reference(synthetic(count)):
            for i, child in enumerate(children):
                raw = child.stdout.readline()
                if not raw:
                    raise AssertionError(f"binary={i} record={expected['record']} unexpected EOF")
                if i and raw == baseline:
                    continue
                actual = json.loads(raw)
                try:
                    if not i:
                        baseline, view = raw, actual
                        verify(view, **expected)
                    else:
                        verify(actual, **view)
                        if actual != view:
                            raise AssertionError(f"record={view['record']} extra fields={actual.keys()-view.keys()}")
                except AssertionError as mismatch:
                    raise AssertionError(f"binary={i} {mismatch}") from None
        for child in children:
            assert not child.stdout.readline(), "unexpected extra replay output"
            assert child.wait() == 0


def check_gap(binaries):
    with TemporaryDirectory() as temp:
        sample = Path(temp) / "gap"
        subprocess.run([binaries[0], "record", sample], input="\n".join(seven), text=True,
                       stdout=subprocess.DEVNULL, check=True)
        for i, binary in enumerate(binaries):
            rows = list(map(json.loads, subprocess.check_output([binary, "replay", sample, "--known"]).splitlines()))
            seven_views(rows)
            if not i:
                base = rows
            for first, row in zip(base, rows):
                verify(row, **first)
                verify(row, known_bids=row["bids"], known_asks=row["asks"])


def timed(binary, sample, stats):
    start_ms = time.time_ns() // 1_000_000
    start = time.monotonic()
    with subprocess.Popen([binary, "replay", sample], stdout=subprocess.DEVNULL) as child:
        _, status, usage = os.wait4(child.pid, 0)
        elapsed = time.monotonic() - start
        child.returncode = os.waitstatus_to_exitcode(status)
        assert child.returncode == 0
    return dict(start_ms=start_ms, elapsed_s=round(elapsed,6),
                records_per_s=round(stats["records"]/elapsed),
                publications_per_s=round(stats["publications"]/elapsed),
                updates_per_s=round(stats["updates"]/elapsed),
                cpu_s=round(usage.ru_utime + usage.ru_stime, 5),
                rss_kib=usage.ru_maxrss // (1024 if sys.platform=="darwin" else 1))


def order(versions, repeats):
    # 第 0 轮预热，后续按 A/B、B/A 交替。
    for trial in range(repeats+1):
        for version in versions if trial % 2 else reversed(versions):
            yield trial, version


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--source", type=Path, help="复用上一次已核验的 input.tsv 和 sample")
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--count", type=int, default=120000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--offline-only", action="store_true")
    args = parser.parse_args()
    if not __debug__ or min(args.repeats, args.count)<1:
        parser.error("expected positive repeat/count and enabled assertions")
    args.output.mkdir()
    source = args.source or args.output
    if args.source and not (source / "sample").is_dir():
        parser.error("missing source sample")
    versions = {"base": args.baseline}
    if args.candidate:
        versions["candidate"] = args.candidate
    binaries = list(versions.values())
    stats = prepare(args.baseline, source, args.count)
    sample = source / "sample"
    seal = {f.name: sha256(f) for f in sorted(sample.iterdir())}
    if args.source:
        assert seal == json.loads((source / "checksums.json").read_text()), "source checksums changed"
    (args.output / "checksums.json").write_text(json.dumps(seal, indent=2)+"\n")
    with (args.output / "results.jsonl").open("x") as output:
        def log(phase, **data):
            line = json.dumps(dict(phase=phase, **data))
            print(line, file=output, flush=True)
            print(line, flush=True)
        log("input", **stats, binaries={k:sha256(v) for k,v in versions.items()})
        try:
            check_gap(binaries)
            compare(binaries, sample, args.count)
        except AssertionError as mismatch:
            log("mismatch", error=str(mismatch))
            raise
        log("verified", hand=7, records=stats["records"], mismatch=None)
        for trial, version in order(versions, args.repeats):
            log("replay", trial=trial, version=version, **timed(versions[version], sample, stats))
        assert {f.name: sha256(f) for f in sample.iterdir()} == seal, "recording changed"
        if args.offline_only:
            return
        for rate in ((8000,) if args.candidate else (10, 1000, 8000)):
            modes = [(True, True)] if args.candidate else [(True, True), (False, True), (True, False), (False, False)]
            signature = None
            for trial, version in order(versions, args.repeats):
                for disk, board in modes if trial % 2 else reversed(modes):
                    raw = args.output / f"{version}-{rate}-{int(disk)}-{int(board)}-{trial}.json"
                    result = measure(versions[version], rate, 2, disk, board, raw)
                    if signature is None:
                        signature = result["sha256"]
                    assert result["sha256"] == signature, "live fixture changed"
                    log("live", trial=trial, version=version, **result)


if __name__ == "__main__":
    main()
