# TickReplay

用 C++20 重建 L2 价位簿。采集、历史回放和故障实验使用同一个程序，各进程独立运行。默认使用合成输入。程序不需要交易凭据，不提供下单功能。

## 本地构建

需要支持 C++20 的 GCC 或 Clang、CMake 3.20+、Boost.JSON、Boost.Beast、OpenSSL 和 Python 3。以 Debian 13 为例，在安装依赖后从仓库根目录运行以下命令。

```sh
sudo apt-get install g++ cmake ninja-build libboost-json-dev libssl-dev openssl python3
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 2
ctest --test-dir build --output-on-failure
```

## 离线看一次缺口和恢复

```sh
run=$(mktemp -d)
build/tickreplay record "$run/btc" < examples/seven.tsv > "$run/first.jsonl"
build/tickreplay replay "$run/btc" > "$run/replay.jsonl"
cmp "$run/first.jsonl" "$run/replay.jsonl"
```

每行按制表符分隔接收时间（UTC 毫秒）、连接号、同步轮次、类型、原始消息。只看盘口可使用 `build/tickreplay book < examples/seven.tsv`。默认标的为 BTCUSDT，价格和数量步长均为 1。输出的价格是 tick 数，数量是 step 数，乘对应步长后得到原单位。

| 记录号 | 当前可信盘口 | 最后可信 L | 发布次数 |
|---|---|---:|---:|
| 1 | 等待快照 | 0 | 0 |
| 2、3 | 买一 100 × 7，第 3 条重复 | 101 | 1 |
| 4 | 买一 99 × 4 | 103 | 2 |
| 5、6 | 缺失 104–105，等待新快照 | 103 | 2 |
| 7 | 买一 99 × 6，历史缺口保留 | 111 | 3 |

第 3 条虽然没有改变盘口，仍占用一条原始记录。若写盘或处理确认缺了第 3 条，超时后只能开放第 1–2 条，后面五条均为未知。

## 检查录制边界

```sh
build/tickreplay record "$run/partial" --omit-market 3 < examples/seven.tsv > /dev/null
cat "$run/partial/1.json"
build/tickreplay replay "$run/partial" | wc -l
```

把 `--omit-market` 换为 `--omit-disk` 可模拟另一路确认缺失。两次录制需使用不同的新目录。合成命令支持 `--lag-market`、`--lag-disk` 和 `--lag-result`，数值表示积压条数。只读回放按段首记录号查找已发布的清单。活动段或等待确认的段即使存在二进制文件，也不对回放开放。每段从首条记录起满 5 分钟或满 128 MiB 即轮转，单条记录不会拆开。

## 外部 L2 快照

```sh
build/tickreplay csv examples/snapshots.csv ETHUSDT spot UTC ms 0.5 0.01
```

使用带表头的简单 CSV，字段中不含逗号或换行。接收 UTC 毫秒、单个市场和单个标的。最后两个参数是价量步长。不同采样点之间没有可推断的更新 ID，纯快照不可用于增量丢失实验。
