"""独立后台任务的 Linux 资源上限和异常终止，不动测试外的任何进程。"""
import hashlib
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from isolation_load import capture, frame, payload, symbols, wait
from test_experiments import register, wait_for, post, request, http


def children(parent):
    found = {}
    # 只检查本次 live 的直接子进程，验证映像后才允许发送测试信号。
    for path in Path(f"/proc/{parent}/task").glob("*/children"):
        for text in path.read_text().split():
            process = Path("/proc") / text
            assert (process / "exe").samefile(sys.argv[1])
            mode = (process / "cmdline").read_bytes().split(b"\0")[1].decode()
            found[mode] = int(text)
    assert set(found) == {"play", "fault"}
    return found


def check_limits(pid):
    assert os.getpriority(os.PRIO_PROCESS, pid) >= 10
    assert "NoNewPrivs:\t1" in Path(f"/proc/{pid}/status").read_text()
    limit = resource.prlimit(pid, resource.RLIMIT_AS)[0]
    size = int(Path(f"/proc/{pid}/statm").read_text().split()[0])*os.sysconf("SC_PAGE_SIZE")
    assert 0 < limit <= size + 256*1024**2, (limit, size)
    priority = subprocess.check_output(["ionice", "-p", str(pid)], env=dict(os.environ, LC_ALL="C"))
    assert priority.startswith(b"idle"), priority


def digests(root):
    return {file: hashlib.sha256(file.read_bytes()).hexdigest() for file in (root / "eth").iterdir()}


def exercise(root):
    catalog = register(root)
    before = digests(root)
    options = ["--datasets", catalog, "--mock-market-limit", "64", "--mock-market-ms", "15"]
    with capture(root, *options) as (port, channels, pid), http(port, "/events") as slow:
        assert slow.status == 200
        auth = {"X-TickReplay-Session": request(port, "/api/jobs")["session"]}
        base = {"symbol": "ETHUSDT", "dataset": "eth", "from": 1000, "to": 1070}
        play = post(port, "jobs", dict(base, mode="replay"), **auth)["task_id"]
        wait_for(port, play, state="paused")
        plan = dict(action="drop", record=3, recovery="simulated", seed=7)
        fault = post(port, "jobs", dict(base, mode="fault", plan=plan), **auth)["task_id"]
        wait_for(port, fault, state="running")
        assert play != fault
        if sys.platform == "linux":
            tasks = children(pid)
            for child in tasks.values():
                check_limits(child)

        # 让 BTC 排队。实际向本次故障任务发 SIGKILL，回放保持原先的手动暂停。
        channels["BTCUSDT"].put(b"".join(frame(payload("BTCUSDT", i).encode()) for i in range(2, 63)))
        for task in (play, fault):
            wait_for(port, task, throttled=True)
        post(port, "control", dict(task_id=play, action="step"), 400, **auth)
        if sys.platform == "linux":
            time.sleep(.04)
            for child in tasks.values():
                assert Path(f"/proc/{child}/stat").read_text().split()[2] == "T"
            descriptor = os.pidfd_open(tasks["fault"])
            try:
                signal.pidfd_send_signal(descriptor, signal.SIGKILL)
            finally:
                os.close(descriptor)
            wait_for(port, fault, state="failed", reason="signal 9", throttled=False)
        else:
            post(port, "control", dict(task_id=fault, action="stop"), **auth)
            wait_for(port, fault, state="stopped", reason="user", throttled=False)
        for symbol in symbols[1:]:
            channels[symbol].put(frame(payload(symbol, 2).encode()))
        recovered = wait_for(port, play, state="paused", record=0, throttled=False)
        assert recovered["throttle_ms"] > 0
        post(port, "control", dict(task_id=play, action="step"), **auth)
        assert wait_for(port, play, record=1)["view"]["symbol"] == "ETHUSDT"
        quality = wait(port, lambda lane: lane["L"] == (162 if lane["symbol"] == "BTCUSDT" else 102))
        assert {lane["symbol"] for lane in quality["symbols"]} == set(symbols)
        assert all(lane["recording"] == "recording" and not lane["recording_missing"] and
                   not lane["market_drops"] for lane in quality["symbols"])
        print("throttle_ms", recovered["throttle_ms"], "captured",
              [(lane["symbol"], lane["market_peak"], lane["L"]) for lane in quality["symbols"]])
    assert before and digests(root) == before


with TemporaryDirectory() as tmp:
    if sys.platform == "linux":
        probe = Path(sys.argv[1]).resolve().with_name("check_offline")
        subprocess.run([probe], cwd=tmp, check=True)
    exercise(Path(tmp))
