# Linux 长期运行取证

对应 V12、V19。脚本只请求本机回环 `/health`，分析时只读本地文件并调用同版本的 `tickreplay inspect`。它不启动服务、不切断网络、不改录制文件。模拟输入只能验证工具。真实验收仍需获准的 Linux 环境、至少 26 小时记录、三标的完整采集日和人工核查。

## 运行前

按 [部署说明](README.md) 检查地区、数据使用范围、时钟同步和留存许可。只用获准的独立测试实例，确认恢复网络的管理通道独立于被测链路。检查 `journalctl` 留存时间足以覆盖全程。证据目录放在受控且空间充足的本地卷上，原始数据和系统日志均不对外公开。

以下示例在项目根目录执行。核对已部署程序与构建产物的 SHA-256、版本、构建选项和机器规格。若二进制与当前提交不对应，请改用实际部署版本。服务用 `--all --web 8080`，三个标的为 BTCUSDT、ETHUSDT、SOLUSDT，订阅 `@depth@100ms`，快照上限 1000。

```sh
umask 077
set -C
run=$(mktemp -d "$HOME/tickreplay-evidence.XXXXXXXX")
exe=/usr/local/bin/tickreplay
version=$(git rev-parse HEAD)
sha256sum build/tickreplay "$exe" > "$run/binaries.txt"
cat "$run/binaries.txt"
date -u +%FT%TZ > "$run/before.txt"
lscpu > "$run/cpu.txt"
free -b > "$run/memory.txt"
df -B1 /var/lib/tickreplay > "$run/space-before.txt"
systemctl show tickreplay -p MainPID -p NRestarts -p ActiveEnterTimestamp > "$run/service-before.txt"
```

## 采样与观察

留足故障和封存时间，示例为 30 小时。默认每 5 秒一次，支持 1 至 60 秒。应在稳定的终端会话中运行，避免采样进程随 SSH 断开。输出以独占新建方式逐行刷新，保留首行机器信息和失败样本。一次短测可使用 `--seconds 0`。

```sh
python3 deploy/soak.py sample "$run/health.jsonl" --version "$version" --seconds 108000
```

由测试人员在另一个会话记录 UTC 起止时间、操作人、受影响的虚拟网卡或服务、PID、批次、标的、记录号和证据文件位置。以下操作仅在测试实例且各自获准后进行。

1. 尽早安排故障。先确认三个标的均有效。由独立管理通道断开测试实例的**行情网卡**，保留控制台连接。等日志出现连接失败和退避，再恢复同一网卡。不要手动启动采集。核对 PID、`reconnect` 的原因和等待、`book_ready.recovery`、盘口失效期间的空报价及三路记录继续增长。未自动恢复须保留失败现场。
2. 单独记录一次受控进程重启。只对确认过的测试单元操作。核对 `MainPID`、`previous_tail`、新批次的首次同步和三个新目录。明确区分人工重启与服务异常后 systemd 自动拉起。不可将人工启动记为自动恢复。
3. 留出至少一个完整采集日。程序约在每次连接满 23 小时时主动轮换。核对各标的 `planned_rotation`、重订阅和恢复耗时。人为、自然、计划轮换和归因不明的事件分列。未观察到的场景标为“未观察到”。缺口、超时和漏录保留起止边界，未恢复的上界留空。
4. 第八天与空间不足单独用模拟源演练。在同一版本运行 `ctest --test-dir build -R 'test_interruption|test_soak' --output-on-failure`，用临时目录内 8 天前的合成文件确认旧字节保留，检查 `low_space`、`disk_full`、`sync_failed`。实测时另用可调整配额的隔离测试卷，仅将该测试实例的可用量降低至 128 MiB 保护线以下，禁止填满系统盘。记录 `df -B1`、旧文件校验值、`recording interrupted`、实时盘口和告警。释放测试配额后检查 `recording resumed`、`inspect` 中的 `recording_gaps`、回放窗口重新预热及旧文件校验值。保留前后证据，注明注入故障与实际空间不足的区别。

## 核查与报告

等待目标窗口所有分段确认并封存。建议在获准结束测试实例之后，对只读副本或停止写入的目录做完整扫描。使用有权读取录制目录与日志的账号。服务使用动态用户，普通账号可能不能直接读取。不要放宽原始目录权限。导出日志要覆盖采样开始之前和结束之后，保留启动和停止事件。下例导出最近两天，按实际时长调整。示例中的  1 GiB 系统余量仅演示参数，须按部署机器的其他负载设置。

```sh
capture=/var/lib/tickreplay/capture
journalctl -u tickreplay.service --since '2 days ago' --no-pager --all -o json > "$run/journal.jsonl"
systemctl show tickreplay -p MainPID -p NRestarts > "$run/service-after.txt"
df -B1 /var/lib/tickreplay > "$run/space-after.txt"
python3 deploy/soak.py report "$run/health.jsonl" --root "$capture" --exe "$exe" \
  --journal "$run/journal.jsonl" --system-reserve-bytes 1073741824 > "$run/report.json"
sha256sum "$run/"*.json* > "$run/evidence.sha256"
```

- 时间均为 UTC 毫秒，`elapsed_ms` 来自采样进程单调时钟。间隔超过设定值的 1.5 倍、两时钟增量相差超过 1 秒、HTTP 失败、标的缺失或换批的区间计入 `unknown_ms`。`observed_ms` 是其余区间之和。满 26 小时最多得到 `operator_review`，仍须人工复核事件及部署条件。
- `symbols` 按标的列出各批次、接收计数增量（含控制记录）、行情与录制队列峰值、滞后、恢复阶段、录制缺口和最后一次采样时的未确认区间。`invalid_ms`、`interrupted_ms` 用每个已知区间起点的状态估算，可能漏掉短故障。用 `journal_events` 和完整日志补查。`inspection` 为逐条核验结果，`batch_file_bytes` 是扫描时该标的整批文件的逻辑字节数，可能含采样范围外的文件。
- `cpu_seconds` 累加同批次已知区间的进程 CPU 秒数，`rss_peak_bytes` 是进程采样峰值，`filesystem_growth_bytes` 是文件系统可用量首末差，包含其他写入。三个标的共享进程，不按比例分摊 CPU 或 RSS。
- 选择首个三路同时连续至少 24 小时的采样区间，按各标的起点接收号加一至终点接收号统计。故障、换批、漏采、市场缺口计数变化或录制中断后重新计时。允许有日志和封存记录相互印证且已恢复的计划轮换，照常报告不可用时长。深度间隔超过 60 秒、窗口内未完整封存、原始记录或侧文件校验失败、日志缺少边界或未给系统余量时，`seven_days` 为空，检查 `estimate_blocker`。采样不足应延长运行并保留原报告。模拟完整日只能生成 `simulation_seven_days`。
- 可用 `tickreplay inspect DIR --measure FIRST LAST` 复核编号闭区间。`raw` 包括增量和控制载荷，快照单列。`record_headers` 包括帧头、类型、校验和分段头。分段头、清单和进度文件归入每段首条记录。检查点与索引按记录号归属。`journal_export` 是该时段服务日志 JSON 导出字节数，含换行。journald 混合多个单元且可能压缩，请另存系统日志实际占用与留存策略，不能把导出量当成 journald 的物理分配。
- 七天数据量按各类逻辑字节总数乘以七天、除以实际窗口时长并向上取整。另列每标的一个 128 MiB 分段的封存余量和指定的系统余量。按实际峰值、文件系统分配和日志保留策略复核余量。程序不会自动删除旧段。
