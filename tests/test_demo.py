"""示例使用回环源，命令结束后可以逐标的独立回放。"""
import json
from pathlib import Path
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
