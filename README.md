# TickReplay

用 C++20 重建 L2 价位簿。采集、历史回放和故障实验使用同一个程序，各进程独立运行。默认使用合成输入。程序不需要交易凭据，不提供下单功能。

已在 macOS 和隔离 Debian 虚拟机用合成输入验收。真实行情、云主机长跑和容量估算仍待核实数据许可及部署地点。可直接查看[分项验收](docs/验收记录.md)、[审查记录](docs/审查记录.md)、[故障复测](docs/故障复测.md)、[合成基准](docs/性能基准.md)和[单项优化对照](docs/优化实验.md)。

## 本地构建

需要支持 C++20 的 GCC 或 Clang、CMake 3.20+、Boost.JSON、Boost.Beast、OpenSSL 和 Python 3.9+。Linux 的看板离线任务需要启用 Landlock ABI 3 或更新版本，编译时需要含 `LANDLOCK_ACCESS_FS_TRUNCATE` 的内核头文件。进程隔离测试还需 `/proc`、支持 `pidfd_open` 的内核及 `ionice`。以 Debian 13 为例，在安装依赖后从仓库根目录运行以下命令。

```sh
sudo apt-get install g++ cmake ninja-build libboost-json-dev libssl-dev openssl python3 util-linux
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 2
ctest --test-dir build --output-on-failure
```

## 一分钟试用看板

```sh
python3 examples/demo.py build/tickreplay "$(mktemp -d)/capture" --all --web 8080 > /dev/null
```

打开 [本机看板](http://127.0.0.1:8080)。用 Ctrl+C 停止。模拟采集写入新建的临时目录。另有三份演示数据，随演示进程退出清理。

- 选择 `eth-minute`，创建回放，初始暂停。单步两次得到首个可信盘口。可调整倍速，或定位到 `1700000020000`，此时记录号为 22、L 为 121。刷新后可以继续操作同一任务。
- 选择 `btc-gap`，定位到 `1001`。第 5 条显示缺少更新 104–105。单步到第 7 条，买一恢复至 99 × 6。
- 选择 `eth-csv`，只查看 1000 和 1500 ms 两个采样点。

### 在看板复现一次丢失

选择“故障实验”，使用 `eth-minute` 全区间。将触发记录设为 3、故障类型设为“缺失”、恢复依据设为“允许模拟快照”，保留种子 7。启动后点击时间线各节点，对比同一时刻的两路盘口。

| 源记录 | 实验观察 |
|---|---|
| 3 | 正常路收到增量，故障路没收到。实验知道两路已经分歧。 |
| 4 | 接收端发现缺少更新 102，故障路撤销报价。 |
| 5 | 重新同步。快照只取自此时正常路已经知道的状态。 |
| 6 | 故障路追平。从失效算起经过 2,000 虚拟毫秒。 |

“复现原计划”会创建独立任务。改为丢第 62 条，后面没有新输入，接收端只能报告未知。故障实验只作用于单标的增量录制。页面最多保留 12 个关键时点，前 5 个各展示 350 毫秒，不计入虚拟耗时。

### 登记自己的离线材料

为演示命令或 `live` 命令追加 `--datasets FILE`，用本地 JSON 文件替换演示登记表。以下路径相对登记表解析。录制须是已封存的单标的目录。只登记可信的静态文件，启动时扫描一次。处理大文件会增加启动耗时。

```json
[
  {"id":"btc","type":"recording","path":"btc","symbol":"BTCUSDT"},
  {"id":"eth","type":"csv","path":"snapshots.csv","symbol":"ETHUSDT","market":"spot","tick":"0.5","step":"0.01"}
]
```

看板通过 `GET /api/jobs` 获取登记结果和任务进度。`POST /api/jobs` 和 `POST /api/control` 仅接受同源 JSON 请求，使用本次服务返回的 `X-TickReplay-Session` 令牌。页面只传登记编号。最多并行 8 个离线任务，保留最近 32 个任务的状态。页面刷新保留任务，服务进程重启后任务结束。

[Linux 常驻与监控](deploy/README.md)使用非特权用户。可在服务配置中设置 `TICKREPLAY_DATASETS` 指向服务可读的登记表。用 SSH 隧道访问回环端口。参见[持续采样](deploy/soak.md)、[资源隔离](docs/资源隔离.md)和[验收记录](docs/验收记录.md)。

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

把 `--omit-market` 换为 `--omit-disk` 可模拟另一路确认缺失。两次录制需使用不同的新目录。合成命令支持 `--lag-market`、`--lag-disk` 和 `--lag-result`，数值表示积压条数。只读回放按段首记录号查找已发布的清单。活动段或等待确认的段即使存在二进制文件，也不对回放开放。部分封存的段只可播放已确认前缀。停录恢复后，`inspect` 的 `recording_gaps` 和 `recording_gap_reasons` 按顺序对应。回放、定位与导出中的 `recording_gap_reason` 区分行情过载和写盘故障。每段从首条记录起满 5 分钟或满 128 MiB 即轮转，单条记录不会拆开。

`verified` 表示双路确认进度，`available_to` 表示已开放的末条记录号，遇到空洞还需查看 `recording_gaps`。只存在活动段时，即使有确认进度，`available_to=null`、`replayable=false`。定位到尚未封存的时间会返回 `unknown_tail`，不会沿用前一段的报价。

实时连接等待 `exchangeInfo` 时先保存原始帧。若在此期间停机，`inspect` 返回 `reason=metadata_pending`，`durable` 仅表示原文的落盘位置。未取得精度的原文不开放回放。若元数据稍后有效，则以同批次封存清单的精度为准。此类录制需要使用支持该头部的新版读取程序。

## 外部 L2 快照

```sh
build/tickreplay csv examples/snapshots.csv ETHUSDT spot UTC ms 0.5 0.01
```

使用带表头的简单 CSV，字段中不含逗号或换行。接收 UTC 毫秒、单个市场和单个标的。最后两个参数是价量步长。不同采样点之间没有可推断的更新 ID，纯快照不可用于增量丢失实验。

## 核查、定位和控制回放

| 命令 | 用途 |
|---|---|
| `inspect DIR` | 只读扫描，报告最后可信记录、最近有效盘口、首个坏位置和未知区间。 |
| `reindex DIR` | 校验封存记录后重建时间索引。保留旧索引为 `.bad`，不修补损坏的原始字节。 |
| `seek DIR MS` | 按 UTC 接收毫秒查找。相同时刻按记录号排序，从最近的可用检查点继续。 |
| `play DIR [--from MS] [--to MS] [--speed 2] [--paused]` | 单标的回放。时间范围含两端，默认原速，`--speed full` 不等待。 |

```sh
build/tickreplay inspect "$run/btc"
build/tickreplay seek "$run/btc" 1001
printf 'step\nstep\nstatus\nspeed full\nresume\n' | build/tickreplay play "$run/btc" --paused
```

交互模式下还可逐行输入 `pause`、`speed 0.5` 或 `stop`。查询 1001 时应看到 `valid=false`、`gap_interval=[104,105]` 和 `next_valid_record=7`。第 7 条的盘口只在收到该条后可见。检查点不兼容或校验失败时回退到更早起点。定位到两条记录之间时，`virtual_ms` 是定位目标，`receive_ms` 保留前一条的接收时刻。接着播放只等待剩余时间。

### 离线故障实验

```sh
build/tickreplay fault "$run/btc" BTCUSDT duplicate 4
build/tickreplay fault "$run/btc" BTCUSDT delay 4 --delay-ms 2 --seed 42
```

每次实验只能选择一个已封存标的的一个增量记录号。两路视图分别在 `normal`、`fault`，`source_record` 是原始记录号，`delivery` 是实际投递号。支持 `drop`、`duplicate`、`delay`、`reorder`。调换顺序需要同轮相邻增量。缺少最后一条且没有后续证据时，实验知道发生了丢失，接收端只报告未知。

还可选择 `disconnect`、`late-snapshot`、`rate-limit --retry-ms N` 和 `timeout --timeout-ms N`。先填动作和源记录号，再填可选参数。默认只用录制中的快照恢复。加 `--recovery simulated` 可使用正常路径截至当时已核实的状态生成模拟快照。报告末行列出首次分歧、失效、重新同步、快照和追平位置。耗时为虚拟毫秒，不能据此推断真实网络的故障原因或恢复时间。

## 接入边界

网络命令只处理公开 L2 深度。未确认使用人和服务器地区、接收、云端留存、衍生计算、私人展示及导出许可前，使用本地模拟源。真实接入需要显式选择 `--authorized-binance`。不要将真实采集结果提交到版本库。服务只访问公开市场数据域名，不需要账号、交易密钥或私有请求头。

### 四项特征

中间价以 `mid_twice` 保存两倍 tick 数，可表示半个 tick。价差以 tick 为单位。五档不平衡度要求两侧各有五档可信深度。60 秒均值以增量事件时间为准，用前一价差乘持续时长，截取窗口边界。预热、断线、交叉和缺侧都可能让结果为空，具体原因在 `feature_reasons`。事件时间倒退重新预热，盘口顺序仍由 ID 决定。录制、定位和回放复用相同计算。

## 在本机演示三标的采集

```sh
python3 examples/demo.py build/tickreplay "$run/capture" --all --duration-ms 12000
```

示例通过本机回环 TLS 模拟公开行情，使用临时证书。三个标的每 100 ms 产生一批输入，事件时间每批推进一秒，以便在短时间内观察 60 秒窗口完成预热。不要将这些数值解释成实际行情或持续运行时长。去掉 `--all` 只采集 BTCUSDT。每次运行创建 `采集目录/批次/标的`，可将单个标的目录传给 `replay`。

## 导出研究数据

```sh
build/tickreplay export "$run/normal.csv" replay "$run/btc" BTCUSDT
build/tickreplay export "$run/experiment.csv" fault "$run/btc" BTCUSDT duplicate 4
```

输出须为录制目录之外的新文件。普通回放和故障实验均可追加 `--from MS --to MS`。故障结果用 `path` 区分原始对照和模拟投递，用 `source_record` 追溯原记录号。未实际投递的批次不会出现在模拟路径。程序默认只允许导出合成及模拟源，真实数据须先核实导出许可。
