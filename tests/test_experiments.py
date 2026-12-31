"""通过 HTTP 和独立 CLI 对照同一故障任务的过程和结论。"""
from test_jobs import write_registry, wait_for, post, dashboard, request, http
from test_fault import experiment, stream
from test_record import run
from pathlib import Path
from tempfile import TemporaryDirectory
import json


def register(root):
    catalog, _ = write_registry(root)
    files = json.loads(catalog.read_text())
    run("record", root / "eth", "ETHUSDT", rows=stream("ETHUSDT"))
    files.insert(0, dict(id="eth", path="eth", type="recording", symbol="ETHUSDT"))
    catalog.write_text(json.dumps(files))
    return catalog


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        catalog = register(root)
        base = dict(mode="fault", dataset="eth", symbol="ETHUSDT", to=1070)
        base["from"] = 1000
        plan = dict(action="drop", record=3, recovery="simulated", seed=7)
        with dashboard(root, "--datasets", catalog) as port:
            initial = request(port, "/api/jobs")
            token = {"X-TickReplay-Session": initial["session"]}

            def start(settings, status=200, **overrides):
                return post(port, "jobs", dict(base, plan=settings) | overrides, status, **token)

            task = start(plan)["task_id"]
            result = wait_for(port, task, state="done")
            expected = experiment(root / "eth", "drop", 3, "--to", "1070", "--recovery", "simulated", "--seed", "7")
            assert result["summary"] == expected[-1] and result["plan"] == plan
            assert result["summary"]["first_difference"]["record"] == 3
            assert result["summary"]["recovered"]["record"] == 6
            assert result["view"]["normal"] == expected[-2]["normal"]
            assert result["view"]["fault"] == expected[-2]["fault"]
            assert "raw" not in json.dumps(result) and "path" not in json.dumps(result)
            for change in ({"symbol": "BTCUSDT"}, {"dataset": "points"}, {"dataset": "live"}, {"mode": "live"},
                           {"from": 1020}, {"to": 1000}, {"command": "stop"}):
                start(plan, 400, **change)
            for patch in (dict(record=2), dict(record=10), dict(seed=-1), dict(action="live"), dict(path="abc"),
                          dict(recovery="live"), dict(action="timeout"), dict(action="reorder", record=9),
                          dict(action="late-snapshot", record=1), dict(action="delay", delay_ms=0),
                          dict(action="duplicate", delay_ms=1), dict(action="rate-limit", retry_ms=-2)):
                start(plan | patch, 400)
            # 即使时长本身有效，两个入口都要拒绝其他故障的参数。
            for action, option in (("delay", "retry"), ("rate-limit", "timeout"), ("timeout", "delay")):
                start(dict(plan, action=action, recovery="recorded") | {option + "_ms": 15}, 400)
                error = run("fault", root / "eth", "ETHUSDT", action, "3", "--" + option + "-ms", "15", fail=True)
                assert "invalid fault option" in error
            assert len(request(port, "/api/jobs")["jobs"]) == 1
            assert initial["datasets"][0]["suggested_record"] == 3

            for action, options in [("duplicate", {}), ("reorder", {}), ("delay", {"delay_ms": 15}),
                                    ("disconnect", {}), ("late-snapshot", {}), ("rate-limit", {"retry_ms": 15}),
                                    ("timeout", {"timeout_ms": 15, "recovery": "recorded"})]:
                chosen = dict(plan, action=action) | options
                completed = wait_for(port, start(chosen)["task_id"], state="done")
                args = ["--to", "1070", "--from", "1000", "--seed", "7", "--recovery", chosen["recovery"]]
                for key in ("timeout_ms", "delay_ms", "retry_ms"):
                    if key in chosen:
                        args.extend(["--" + key.replace("_", "-"), str(chosen[key])])
                assert completed["summary"] == experiment(root / "eth", action, 3, *args)[-1]

            # 即使 SSE 重连错过中间帧，也能逐个查看关键时点的两路原始状态。
            first = request(port, "/api/live")
            for _ in range(2):
                with http(port, "/events?task_id=" + task) as stream:
                    frame = json.loads(stream.readline()[6:])
                    assert frame["mode"] == "fault" and frame["task_id"] == task and frame["state"] == "done"
                    assert frame["summary"] == result["summary"]
                    assert frame["moments"][0]["source_record"] == 3
                    assert all(item["symbol"] == "ETHUSDT" and item["task_id"] == task for item in frame["moments"])
                    snap = next(item for item in frame["moments"] if "snapshot" in item["milestones"])
                    assert snap["snapshot_origin"] == "normal" and snap["source_record"] == 5
                    assert not snap["fault"]["valid"] and snap["normal"]["valid"]

            retry = wait_for(port, start(plan)["task_id"], state="done")
            assert retry["summary"] == result["summary"]
            last = wait_for(port, start(dict(plan, record=9))["task_id"], state="done")
            assert last["summary"]["injected_loss"] == 9 and last["summary"]["receiver_observation"] == "unknown"

            files = {file: file.read_bytes() for file in (root / "eth").iterdir()}
            replay = post(port, "jobs", dict(base, mode="replay"), **token)["task_id"]
            wait_for(port, replay, state="paused")
            other = start(plan)["task_id"]
            wait_for(port, other, state="running")
            post(port, "control", dict(task_id=other, action="step"), 400, **token)
            post(port, "control", dict(task_id=other, action="stop"), **token)
            wait_for(port, other, state="stopped", reason="user")
            post(port, "control", dict(task_id=replay, action="step"), **token)
            assert wait_for(port, replay, record=1)["view"]["mode"] == "replay"
            assert request(port, "/api/live")["task_id"] == first["task_id"]
            assert {file: file.read_bytes() for file in (root / "eth").iterdir()} == files

            # 登记后源离线，子进程错误退出，不向客户端泄露文件路径。
            (root / "eth").rename(root / "offline")
            failed = wait_for(port, start(plan)["task_id"], state="failed")
            assert failed["reason"] == "exit 1" and str(root) not in str(failed)
            post(port, "control", dict(task_id=replay, action="step"), **token)
            wait_for(port, replay, record=2)
