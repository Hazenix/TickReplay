"""只读回环状态和封存证据。运行方法见 deploy/soak.md。"""
import argparse
from bisect import bisect_right
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import platform
import subprocess
import time


SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
FIELDS = """symbol batch source valid connected reason age_ms gap_count reconnects market_peak
            disk_peak market_drops recording recording_missing recording_error recording_gap_first
            recording_gap_last received verified persist_lag_ms last_recovery""".split()


def health(port):
    connection = HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET", "/health")
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        view = json.loads(response.read(2 * 1024 * 1024))
        if view["mode"] != "live" or not view["alive"]:
            raise ValueError("live service unavailable")
        lanes = [{key: lane[key] for key in FIELDS if key in lane} for lane in view["symbols"]]
        return dict(symbols=lanes, cpu_seconds=view["cpu_seconds"], rss_bytes=view["rss_bytes"],
                    free_bytes=view["free_bytes"], utc_ms=view["now_ms"])
    finally:
        connection.close()


def sample(args):
    try:
        memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (OSError, ValueError):
        memory = None
    meta = dict(version=args.version, timezone="UTC", system=platform.system(), kernel=platform.release(),
                architecture=platform.machine(), cpu_count=os.cpu_count(), ram_bytes=memory,
                symbols=SYMBOLS, subscription="@depth@100ms", snapshot_limit=1000,
                interval_ms=args.interval * 1000, requested_seconds=args.seconds)
    with args.samples.open("x", encoding="utf8") as output:
        print(json.dumps(meta), file=output, flush=True)
        start = time.monotonic_ns()
        while True:
            elapsed = (time.monotonic_ns() - start) // 1_000_000
            try:
                point = health(args.port)
            except (OSError, HTTPException, KeyError, TypeError, ValueError) as error:
                point = dict(utc_ms=time.time_ns() // 1_000_000, error=f"{type(error).__name__}: {error}")
            print(json.dumps(dict(point, elapsed_ms=elapsed)), file=output, flush=True)
            if elapsed >= args.seconds * 1000:
                break
            # 跳过超时期间错过的周期，不能用补发请求将其填平。
            now = (time.monotonic_ns() - start) / 1e9
            due = min(args.seconds, (int(now // args.interval) + 1) * args.interval)
            time.sleep(max(0, due - now))


def empty_lane():
    return dict(batches=[], received_delta=0, invalid_ms=0, interrupted_ms=0, market_peak=0,
                disk_peak=0, peak_lag_records=0, peak_persist_ms=None, recoveries=[])


def accumulate(summary, view, utc_ms):
    batches = summary["batches"]
    if not batches or batches[-1]["batch"] != view["batch"]:
        batches.append(dict(batch=view["batch"], source=view["source"], start_ms=utc_ms,
                            received=view["received"], recording_gaps=[]))
    batch = batches[-1]
    received, verified = view["received"], view["verified"]
    summary["received_delta"] += max(0, received - batch["received"])
    batch.update(end_ms=utc_ms, received=received, verified=verified,
                 unconfirmed_at_sample=[verified + 1, received] if verified < received else None)
    for field in ("recording_missing", "reconnects", "gap_count", "market_drops"):
        batch[field] = max(batch.get(field, 0), view.get(field, 0))
    if view.get("recording_gap_first"):
        gaps = batch["recording_gaps"]
        first, last = view["recording_gap_first"], view["recording_gap_last"]
        if not gaps or gaps[-1][0] != first:
            gaps.append([first, last])
        else:
            gaps[-1][1] = last
    for field in ("market_peak", "disk_peak"):
        summary[field] = max(summary[field], view[field])
    summary["peak_lag_records"] = max(summary["peak_lag_records"], received - verified)
    if view.get("persist_lag_ms") is not None:
        summary["peak_persist_ms"] = max(summary["peak_persist_ms"] or 0, view["persist_lag_ms"])
    if view.get("last_recovery"):
        recovery = dict(view["last_recovery"], batch=batch["batch"])
        if not summary["recoveries"] or recovery != summary["recoveries"][-1]:
            summary["recoveries"].append(recovery)


def inspect_batch(args, symbol, batch, selected):
    identifier = batch["batch"]
    if not isinstance(identifier, str) or not identifier.isascii() or not identifier.isdecimal():
        raise ValueError("invalid batch id")
    directory = args.root / identifier / symbol
    if directory.parent.is_symlink() or directory.is_symlink():
        raise ValueError("unexpected recording symlink")
    command = [args.exe, "inspect", directory]
    if selected and selected[0]["symbols"][symbol]["batch"] == identifier:
        start, end = (point["symbols"][symbol]["received"] for point in selected)
        command.extend(["--measure", str(start + 1), str(end)])
    try:
        size = 0
        for entry in directory.iterdir():
            if entry.is_symlink():
                raise ValueError("unexpected link in recording")
            if entry.is_file():
                size += entry.stat().st_size
        result = subprocess.run(command, capture_output=True, check=True)
        return dict(json.loads(result.stdout), batch_file_bytes=size)
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        return dict(status="unchecked", error=str(error))


def read_point(line):
    point = json.loads(line)
    lanes = {v["symbol"]: v for v in point.get("symbols", [])}
    if not point.get("error") and (len(point["symbols"]) != len(SYMBOLS) or set(lanes) != set(SYMBOLS)):
        point["error"] = "missing or duplicate symbol"
    point["symbols"] = {} if point.get("error") else lanes
    return point


DAY_MS = 86400000


class Journal:
    def __init__(self, path):
        self.rows = []
        self.incidents = []
        self.rotations = {}
        self.faults = []
        if not path:
            return
        pending = {}
        with path.open("rb") as entries:
            for row in entries:
                item = json.loads(row)
                utc = int(item["__REALTIME_TIMESTAMP"]) // 1000
                self.rows.append((utc, len(row)))
                try:
                    event = json.loads(item.get("MESSAGE", ""))
                except (TypeError, ValueError):
                    continue  # systemd 自身的普通文本也计入导出字节。
                if not isinstance(event, dict) or not event.get("event"):
                    continue
                name, reason = event["event"], event.get("reason")
                key = event.get("batch"), event.get("symbol")
                details = {k: event[k] for k in ("event", "symbol", "batch", "record", "reason",
                           "verified", "recovery", "gap_first", "gap_last", "unknown") if k in event}
                self.incidents.append(dict(details, utc_ms=utc))
                if name in ("reconnect", "book_invalid") and reason == "planned_rotation":
                    pending.setdefault(key, utc)
                elif name == "book_ready" and key in pending:
                    self.rotations.setdefault(key, []).append((pending.pop(key), utc))
                elif name in ("reconnect", "book_invalid", "market_queue_full", "recording interrupted",
                              "shutdown", "shutdown_timeout", "request_failed"):
                    pending.pop(key, None)
                    self.faults.append(utc)
        self.faults.sort()

    def rotating(self, lane, utc):
        ranges = self.rotations.get((lane["batch"], lane["symbol"]), [])
        return any(start <= utc <= end for start, end in ranges)

    def interrupted(self, start, end):
        return bisect_right(self.faults, end) > bisect_right(self.faults, start)

    def size(self, start, end):
        if not self.rows or self.rows[0][0] > start or self.rows[-1][0] < end:
            return None
        return sum(size for when, size in self.rows if start < when <= end)


def eligible(point, journal):
    if not point["symbols"]:
        return False
    for lane in point["symbols"].values():
        if lane["recording"] != "recording" or lane["received"] <= 0:
            return False
        fresh = lane.get("age_ms") is not None and 0 <= lane["age_ms"] <= 60000
        if not (lane["connected"] and lane["valid"] and fresh) and not journal.rotating(lane, point["utc_ms"]):
            return False
    return True


def continuous(previous, point, journal):
    if journal.interrupted(previous["utc_ms"], point["utc_ms"]):
        return False
    for symbol, lane in point["symbols"].items():
        last = previous["symbols"][symbol]
        if lane["received"] < last["received"] or any(lane.get(k, 0) != last.get(k, 0)
                for k in ("source", "recording_missing", "market_drops", "gap_count")):
            return False
    return True


def storage_estimate(report, selected, journal, reserve):
    report["simulation_seven_days"] = None
    if not selected:
        return "no simultaneous continuous 24h window"
    start, end = selected
    begin, stop = start["utc_ms"], end["utc_ms"]
    logs = journal.size(begin, stop)
    if logs is None:
        return "journal export does not bracket measurement"
    sizes = dict(journal_export=logs)
    sources = set()
    for symbol, lane in start["symbols"].items():
        batch = next(b for b in report["symbols"][symbol]["batches"] if b["batch"] == lane["batch"])
        evidence = batch["inspection"]
        if "measurement" not in evidence:
            return f"{symbol}: " + evidence.get("measurement_error", "missing measurement")
        info = evidence["measurement"]
        if any(info[key] != lane[key] for key in ("source", "symbol", "batch")):
            return f"{symbol}: recording identity mismatch"
        sources.add(info["source"])
        tolerance = 60000
        if not (begin - 1000 <= info["first_depth_ms"] <= begin + tolerance and
                stop - tolerance <= info["last_depth_ms"] <= stop + 1000 and
                info["max_depth_interval_ms"] <= tolerance):
            return f"{symbol}: sealed records do not cover samples"
        if not info["deltas"] or info["unplanned_disconnects"]:
            return f"{symbol}: missing depth or unplanned disconnect"
        rotations = journal.rotations.get((lane["batch"], symbol), [])
        if info["planned_rotations"] != sum(begin < when <= recovered <= stop for when, recovered in rotations):
            return f"{symbol}: planned rotations missing or not recovered"
        for key, size in info["bytes"].items():
            sizes[key] = sizes.get(key, 0) + size
    if len(sources) != 1:
        return "mixed sources"
    source = sources.pop()
    if source != "synthetic" and len({v["batch"] for v in start["symbols"].values()}) != 1:
        return "lanes belong to different live batches"
    report["day"] = dict(source=source, start_ms=begin, end_ms=stop, duration_ms=stop - begin, bytes=sizes)
    if not reserve or reserve < 0:
        return "system reserve required"
    total = (sum(sizes.values()) * DAY_MS * 7 + stop - begin - 1) // (stop - begin)
    sealing = len(SYMBOLS) * 128 * 1024**2
    if source == "binance_spot" and report["setup"]["system"] != "Linux":
        return "live measurement requires Linux"
    key = "seven_days" if source == "binance_spot" else "simulation_seven_days"
    report[key] = dict(data_bytes=total, system_reserve_bytes=reserve, sealing_bytes=sealing,
                       total_bytes=total + reserve + sealing)
    return None


def summarize(meta, lines, journal):
    candidate = selected = None
    interval = meta["interval_ms"]
    if not 1000 <= interval <= 60000 or meta["timezone"] != "UTC":
        raise ValueError("invalid sample interval or timezone")
    previous = first = None
    initial_free = None
    report = dict(setup=meta, symbols={s: empty_lane() for s in SYMBOLS}, failures=[], samples=0,
                  observed_ms=0, cpu_seconds=0, rss_peak_bytes=0, filesystem_growth_bytes=None,
                  seven_days=None, coverage_26h="insufficient")
    for line in lines:
        point = read_point(line)
        report["samples"] += 1
        utc = point["utc_ms"]
        if first is None:
            first = point
        if point.get("error"):
            report["failures"].append(dict(utc_ms=utc, error=point["error"]))
        else:
            report["rss_peak_bytes"] = max(report["rss_peak_bytes"], point["rss_bytes"])
            free = point["free_bytes"]
            if free is not None:
                if initial_free is None:
                    initial_free = free
                report["filesystem_growth_bytes"] = initial_free - free
            for symbol, view in point["symbols"].items():
                accumulate(report["symbols"][symbol], view, utc)

        reason = None
        if previous:
            elapsed = point["elapsed_ms"] - previous["elapsed_ms"]
            if elapsed <= 0:
                raise ValueError("duplicate or out-of-order samples")
            if elapsed > interval * 1.5 or abs(utc - previous["utc_ms"] - elapsed) > 1000:
                reason = "sampling gap or clock change"
            elif not previous["symbols"] or not point["symbols"]:
                reason = "health unavailable"
            elif any(previous["symbols"][s]["batch"] != point["symbols"][s]["batch"] for s in SYMBOLS):
                reason = "batch change"
            if reason:
                report["failures"].append(dict(from_ms=previous["utc_ms"], to_ms=utc, error=reason))
            else:
                report["observed_ms"] += elapsed
                report["cpu_seconds"] += max(0, point["cpu_seconds"] - previous["cpu_seconds"])
                for symbol, view in previous["symbols"].items():
                    summary = report["symbols"][symbol]
                    if not view["valid"]:
                        summary["invalid_ms"] += elapsed
                    if view["recording"] != "recording":
                        summary["interrupted_ms"] += elapsed
        # 采样必须连续且采集无损，启动与人工故障后重新寻找完整窗口。
        if selected is None:
            if not eligible(point, journal):
                candidate = None
            elif candidate is None or reason or not continuous(previous, point, journal):
                candidate = point
            elif min(utc - candidate["utc_ms"], point["elapsed_ms"] - candidate["elapsed_ms"]) >= DAY_MS:
                selected = (candidate, point)
        previous = point
    if not first:
        raise ValueError("no samples")
    elapsed = previous["elapsed_ms"] - first["elapsed_ms"]
    report.update(start_ms=first["utc_ms"], end_ms=previous["utc_ms"], elapsed_ms=elapsed,
                  unknown_ms=elapsed - report["observed_ms"])
    report["journal_events"] = [event for event in journal.incidents
                                if report["start_ms"] <= event["utc_ms"] <= report["end_ms"]]
    if report["observed_ms"] >= 26 * 3600000:
        sources = {batch["source"] for summary in report["symbols"].values() for batch in summary["batches"]}
        report["coverage_26h"] = ("operator_review" if sources == {"binance_spot"} and meta["system"] == "Linux"
                                 else "simulation_only")
    return report, selected


def report_run(args):
    journal = Journal(args.journal)
    with args.samples.open(encoding="utf8") as samples:
        report, selected = summarize(json.loads(samples.readline()), samples, journal)
    for symbol, summary in report["symbols"].items():
        for batch in summary["batches"]:
            batch["inspection"] = inspect_batch(args, symbol, batch, selected)
    report["estimate_blocker"] = storage_estimate(report, selected, journal, args.system_reserve_bytes)
    print(json.dumps(report, indent=2, ensure_ascii=False))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(required=True)
    capture = commands.add_parser("sample", help="从本机 /health 采样并新建 JSONL")
    capture.add_argument("samples", type=Path)
    capture.add_argument("--version", required=True)
    capture.add_argument("--port", type=int, default=8080)
    capture.add_argument("--seconds", type=int, default=26 * 3600)
    capture.add_argument("--interval", type=int, default=5)
    capture.set_defaults(action=sample)
    report = commands.add_parser("report", help="检查封存数据与采样，向标准输出写 JSON 报告")
    report.add_argument("samples", type=Path)
    report.add_argument("--root", required=True, type=Path)
    report.add_argument("--exe", required=True, type=Path)
    report.add_argument("--journal", type=Path)
    report.add_argument("--system-reserve-bytes", type=int)
    report.set_defaults(action=report_run)
    args = cli.parse_args()
    if args.action == sample and not (1 <= args.port <= 65535 and args.seconds >= 0 and 1 <= args.interval <= 60):
        cli.error("invalid port, duration or interval (1..60 seconds)")
    try:
        args.action(args)
    except (ValueError, KeyError, OSError) as error:
        cli.error(str(error))


if __name__ == "__main__":
    main()
