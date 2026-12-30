"""示例使用回环源，命令结束后可以逐标的独立回放。"""
import json
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

demo = Path(__file__).resolve().parents[1] / "examples" / "demo.py"
with TemporaryDirectory() as directory:
    subprocess.run([sys.executable, "-B", demo, sys.argv[1], directory, "--all", "--mock-fast",
                    "--duration-ms", "1600"], stdout=subprocess.DEVNULL, check=True, timeout=12)
    batch, = [item for item in Path(directory).iterdir() if item.is_dir()]
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        output = subprocess.check_output([sys.argv[1], "replay", batch / symbol])
        books = [view for view in map(json.loads, output.splitlines()) if view["valid"]]
        assert len(books) >= 2 and books[-1]["L"] > books[0]["L"], symbol
        assert all(view["symbol"] == symbol and view["source"] == "mock"
                   and len(view["bids"]) == len(view["asks"]) == 10 for view in books)

# 看板演示使用临时录制和 CSV，不需要先准备真实数据。
sys.path.insert(0, str(demo.parent))
from demo import register_examples

with TemporaryDirectory() as directory:
    registry = register_examples(sys.argv[1], Path(directory))
    btc, eth, points = json.loads(registry.read_text())
    assert Path(points["path"]).is_file()
    assert len(subprocess.check_output([sys.argv[1], "replay", btc["path"]]).splitlines()) == 7
    output = subprocess.check_output([sys.argv[1], "fault", eth["path"], "ETHUSDT", "drop", "3",
                                      "--recovery", "simulated"])
    summary = json.loads(output.splitlines()[-1])
    assert summary["receiver_gap_record"] == 4 and summary["injected_loss"] == 3, summary

# 只中断启动器，仍要等采集进程完成封存。
with TemporaryDirectory() as directory:
    with subprocess.Popen([sys.executable, "-B", demo, sys.argv[1], directory, "--duration-ms", "8000"],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        assert process.stdout.readline()
        process.send_signal(signal.SIGINT)
        _, log = process.communicate(timeout=10)
        assert process.returncode == 0 and b'"event":"shutdown"' in log, log
