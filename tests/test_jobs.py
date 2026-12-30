"""通过回放进程与 HTTP 控制面核对定位、任务隔离和来源校验。"""
from test_dashboard import dashboard, request, http, Path, TemporaryDirectory, json, time
from test_recovery import seven
from test_record import run


def write_registry(root):
    path = root / "registered"
    original = run("record", path, rows=seven)
    csv = Path(__file__).resolve().parents[1] / "examples/snapshots.csv"
    catalog = root / "catalog.json"
    catalog.write_text(json.dumps([dict(id="day", type="recording", symbol="BTCUSDT", path=path.name),
                                   dict(id="points", type="csv", symbol="ETHUSDT", path=str(csv),
                                        market="spot", tick="0.5", step="0.01")]))
    return catalog, original


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        catalog, original = write_registry(root)
        output = run("play", root / "registered", "--paused", rows=["seek 1000", "step", "seek 1000", "stop"])
        events = [entry for entry in output if entry["kind"] == "event"]
        assert [entry["record"] for entry in events] == [4, 5, 4]
        assert events[0]["bids"] == original[3]["bids"]
        seek = run("play", root / "registered", "--paused", rows=["seek 1001", "stop"])
        assert seek[1]["gap_interval"] == [104, 105] and seek[1]["next_valid_record"] == 7
        assert not seek[1]["valid"] and seek[1]["bids"] == []
        path = json.loads(catalog.read_text())[1]["path"]
        csv = run("play", path, "--csv", "ETHUSDT", "spot", "0.5", "0.01", "--paused",
                  rows=["step", "seek 1500"])
        samples = [entry for entry in csv if entry["kind"] == "event"]
        assert [entry["sample_ms"] for entry in samples] == [1000, 1500]
        assert all("L" not in entry and not entry["incremental"] for entry in samples)


def post(port, route, payload, status=200, **headers):
    return request(port, "/api/" + route, status, method="POST", body=json.dumps(payload),
                   headers={"Origin": f"http://127.0.0.1:{port}", "Content-Type": "application/json", **headers})


def wait_for(port, task, **expected):
    for _ in range(150):
        job = next(job for job in request(port, "/api/jobs")["jobs"] if job["task_id"] == task)
        if all(job.get(key) == value for key, value in expected.items()):
            return job
        time.sleep(.02)
    raise AssertionError((job, expected))


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        catalog, original = write_registry(root)
        trades = root / "trades.csv"
        trades.write_text("price,quantity\n100,1\n")
        files = json.loads(catalog.read_text())
        files.append(dict(files[1], path=trades.name, id="bad"))
        catalog.write_text(json.dumps(files))
        with dashboard(root, "--datasets", catalog) as port:
            first = request(port, "/api/live")
            state = request(port, "/api/jobs")
            assert not state["jobs"] and "path" not in json.dumps(state)
            assert state["rejected"][0]["id"] == "bad"
            day, points = state["datasets"]
            assert (day["from"], day["to"]) == (1000, 1003)
            assert day["gaps"][0]["first"] == 104
            assert points["samples"] == [1000, 1500]
            token = {"X-TickReplay-Session": state["session"]}
            plan = {"mode": "replay", "dataset": "day", "symbol": "BTCUSDT", "from": 1000, "to": 1003}
            post(port, "jobs", plan, 403)
            post(port, "jobs", plan, 403, **token, Origin="http://localhost:9000")
            for patch in (dict(symbol="ETHUSDT"), dict(dataset="bad"), dict(dataset="../day"),
                          dict(path="day"), dict(mode="live"), {"from": 1004}, {"to": 1004}):
                post(port, "jobs", plan | patch, 400, **token)
            assert not request(port, "/api/jobs")["jobs"]
            task = post(port, "jobs", plan, **token)["task_id"]
            wait_for(port, task, state="paused", record=0)

            def control(action, status=200, **extra):
                post(port, "control", dict(task_id=task, action=action) | extra, status, **token)

            control("stop", 400, task_id=first["task_id"])
            control("seek", 400, value=1005)
            control("speed", 400, value="1\nstop")
            control("step", 400, command="stop")
            control("unknown", 400)
            control("seek", value=1000)
            at = wait_for(port, task, state="paused", record=4)
            assert at["view"]["bids"] == original[3]["bids"] and "raw" not in at["view"]
            for _ in range(2):
                with http(port, "/events?task_id=" + task) as stream:
                    frame = json.loads(stream.readline()[6:])
                    assert frame["task_id"] == task and frame["mode"] == "replay" and frame["record"] == 4
            control("step")
            assert not wait_for(port, task, record=5)["view"]["valid"]
            snapshots = dict(plan, dataset="points", symbol="ETHUSDT", to=1500)
            other = post(port, "jobs", snapshots, **token)["task_id"]
            assert other != task
            wait_for(port, other, state="paused")
            control("seek", 400, task_id=other, value=1200)
            control("step", task_id=other)
            assert wait_for(port, other, record=1)["view"]["sample_ms"] == 1000
            control("speed", value="0.001", task_id=other)
            wait_for(port, other, speed=0.001)
            control("resume", task_id=other)
            wait_for(port, other, state="running")
            control("pause", task_id=other)
            wait_for(port, other, state="paused")
            control("stop", task_id=other)
            wait_for(port, other, state="stopped")
            control("step", 400, task_id=other)
            control("speed", value="full")
            control("resume")
            end = wait_for(port, task, state="done", record=7)
            assert end["view"]["mid_price"] == original[-1]["mid_price"]
            control("pause", 400)
            assert len(request(port, "/api/jobs")["jobs"]) == 2
            assert request(port, "/api/live")["task_id"] == first["task_id"]

    # 同一份目录可以同时包含可回放的封存段和待确认的新段。
    import subprocess
    import sys
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        catalog, _ = write_registry(root)
        run("record", root / "partial", "--omit-market", "3", rows=seven)
        files = json.loads(catalog.read_text())
        for name in ("partial", "waiting", "writing"):
            files.append(dict(files[0], id=name, path=name))
        catalog.write_text(json.dumps(files))
        with subprocess.Popen([sys.argv[1], "record", root / "waiting", "--segment-bytes", "1",
                               "--wait-ms", "15000", "--omit-market", "3"], text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as waiting, \
             subprocess.Popen([sys.argv[1], "record", root / "writing"], text=True,
                              stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as writing:
            for process in (writing, waiting):
                process.stdin.write("\n".join(seven[:4]) + "\n")
                process.stdin.flush()
            for _ in range(200):
                if (root / "waiting/4.progress").exists() and (root / "writing/1.progress").exists():
                    break
                time.sleep(.02)
            with dashboard(root, "--datasets", catalog) as port:
                state = request(port, "/api/jobs")
                day, _, partial, pending = state["datasets"]
                assert day["status"] == "complete"
                assert partial["status"] == "partial" and partial["unknown"] == [3,7]
                assert partial["segments"] == [dict(first=1, last=7, status="partial", available_to=2)]
                assert pending["status"] == "waiting"
                assert [part["status"] for part in pending["segments"]] == ["complete", "complete", "waiting", "waiting"]
                assert pending["segments"][-1]["available_to"] is None
                active, = state["rejected"]
                assert active["id"] == "writing" and active["status"] == "writing"
                assert active["segments"][0]["available_to"] is None
                for entry in (pending, partial):
                    assert entry["to"] == 1000
                for entry in (pending, partial, active):
                    request_body = {"mode":"replay", "dataset":entry["id"], "symbol":"BTCUSDT", "from":1000, "to":1001}
                    post(port, "jobs", request_body, 400, **{"X-TickReplay-Session": state["session"]})
