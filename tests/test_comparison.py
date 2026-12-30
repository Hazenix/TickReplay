"""接收端只在已观察到的异常上启动恢复。"""
from pathlib import Path
from tempfile import TemporaryDirectory

from test_book import check
from test_fault import experiment, stream
from test_record import run
from test_recovery import seven

with TemporaryDirectory() as tmp:
    path = Path(tmp) / "source"
    rows = stream("ETHUSDT")
    run("record", path, "ETHUSDT", rows=rows)
    normal = experiment(path, "duplicate")[-1]
    assert normal["first_difference"] is None and normal["invalidated"] is None
    assert normal["recovery"] == "not_needed" and normal["duration_ms"] is None

    known = Path(tmp) / "known"
    run("record", known, rows=seven)
    baseline_gap = run("fault", known, "BTCUSDT", "duplicate", "4")[-1]
    assert baseline_gap["first_difference"] is None and baseline_gap["invalidated"] is None
    assert baseline_gap["receiver_gap_record"] is None and baseline_gap["normal_gap_count"] == 1

    dropped = experiment(path, "drop")
    report = dropped[-1]
    assert report["first_difference"]["record"] == 3
    assert report["first_difference"]["virtual_ms"] == 1010
    assert report["invalidated"]["record"] == 4 and report["invalidated"]["virtual_ms"] == 1020
    assert report["recovered"] is None and report["recovery"] == "no_snapshot"
    assert report["duration_ms"] == 50
    assert all(not row["fault"]["valid"] for row in dropped[3:-1])
    silent = experiment(path, "drop", 9)[-1]
    assert silent["first_difference"]["record"] == 9
    assert silent["injected_loss"] == 9 and silent["receiver_observation"] == "unknown"
    assert silent["invalidated"] is None and silent["resync"] is None and silent["recovered"] is None
    assert silent["deliveries"] == 8

    options = ("--recovery", "simulated")
    recovered = experiment(path, "drop", 3, *options)
    assert recovered == experiment(path, "drop", 3, *options)
    report = recovered[-1]
    assert report["clock"] == "virtual" and report["duration_ms"] == 20
    assert report["invalidated"]["virtual_ms"] == 1020 and report["resync"]["virtual_ms"] == 1030
    assert report["recovered"]["record"] == 6 and report["recovered"]["virtual_ms"] == 1040
    assert report["timing_ms"] == dict(wait=0, resubscribe=10, snapshot=0, catch_up=10)
    simulated = [item for item in recovered if item["action"] == "simulated_snapshot"]
    assert len(simulated) == 1
    snap = simulated[0]
    assert snap["source_record"] == 5 and snap["virtual_ms"] == 1030
    assert snap["snapshot_origin"] == "normal" and snap["normal_advanced"] is False
    check(snap["normal"], L=104, record=5)
    check(snap["fault"], u=104, valid=False, disposition="waiting_bridge")
    for event in recovered[recovered.index(snap) + 1:-1]:
        check(event["fault"], valid=True, L=event["normal"]["L"], bids=event["normal"]["bids"],
              asks=event["normal"]["asks"], gap_count=1)

    early = experiment(path, "drop", 3, *options, "--to", "1020")
    assert early[-1]["recovery"] == "no_snapshot" and early[-1]["snapshot"] is None
    assert early[-1]["deliveries"] == 3
    before_bridge = experiment(path, "drop", 3, *options, "--to", "1030")
    assert before_bridge[-1]["recovery"] == "no_bridge" and before_bridge[-1]["recovered"] is None
    for action in ("reorder", "delay"):
        args = options + (("--delay-ms", "24") if action == "delay" else ())
        result = experiment(path, action, 3, *args)
        assert result[-1]["invalidated"]["record"] == 4 and result[-1]["recovery"] == "recovered"
        late = next(event for event in result if event["action"] == action)
        assert late["fault"]["disposition"] == "stale"

    cut = experiment(path, "disconnect", 3, *options)
    assert cut[2]["fault"]["disposition"] == "disconnect" and cut[2]["fault"]["valid"] is False
    assert cut[-1]["invalidated"]["record"] == 3 and cut[-1]["recovery"] == "recovered"
    assert cut[-1]["receiver_observation"] == "disconnect" and cut[-1]["recovered"]["record"] == 5
    stale = experiment(path, "late-snapshot", 3, *options)
    delayed = next(item for item in stale if item["action"] == "late_snapshot")
    assert delayed["source_record"] == 2 and delayed["virtual_ms"] == 1020
    check(delayed["fault"], disposition="stale", valid=False)
    assert stale[-1]["recovery"] == "recovered"

    rate = experiment(path, "rate-limit", 3, *options, "--retry-ms", "15")
    assert rate[-1]["timing_ms"] == dict(wait=15, resubscribe=5, snapshot=0, catch_up=10)
    assert rate[-1]["recovery"] == "recovered" and rate[-1]["duration_ms"] == 30
    assert rate[3]["delivery"] is None and rate[3]["fault"]["valid"] is False

    timeout = experiment(path, "timeout", 3, "--timeout-ms", "100")
    assert timeout[-1]["recovery"] == "timeout" and timeout[-1]["duration_ms"] == 100
    assert timeout[-1]["recovered"] is None and timeout[-1]["snapshot"] is None
    assert timeout[-1]["timing_ms"]["snapshot"] is None
    assert all(not event["fault"]["valid"] for event in timeout[2:-1])
    assert all(event["action"] != "simulated_snapshot" for event in timeout)

    native = run("fault", known, "BTCUSDT", "drop", "4")
    assert native[-1]["invalidated"]["record"] == 5
    assert native[-1]["snapshot"]["record"] == 7 and native[-1]["recovered"]["record"] == 7
    assert native[-2]["snapshot_origin"] == "recorded"
    rate_wait = experiment(path, "rate-limit", 3, *options)
    assert rate_wait[-1]["recovery"] == "rate_limited"
    assert rate_wait[-1]["timing_ms"]["wait"] == 60
    fast_timeout = experiment(path, "timeout", 3, "--timeout-ms", "5")
    assert fast_timeout[-1]["resync"] is None and fast_timeout[-1]["duration_ms"] == 5
    assert fast_timeout[-1]["deliveries"] == 3
