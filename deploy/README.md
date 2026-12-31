# Linux 个人采集服务

服务默认禁用行情源。仅在获准的 Debian 主机安装，使用 systemd 动态非特权用户。请先检查 `/usr/local/bin/tickreplay`、`/usr/local/bin/tickreplay-start`、`/etc/systemd/system/tickreplay.service`、`/etc/tickreplay.env` 和 `/var/lib/tickreplay` 未被其他部署使用。以下命令适用于首次安装。

```sh
sudo install -m 0755 build/tickreplay deploy/tickreplay-start /usr/local/bin/
sudo install -m 0644 deploy/tickreplay.service /etc/systemd/system/
sudo install -m 0600 deploy/tickreplay.env.example /etc/tickreplay.env
sudo systemd-analyze verify /etc/systemd/system/tickreplay.service
sudo systemctl daemon-reload
```

本机协议验收使用 `TICKREPLAY_MODE=mock`，指定 `TICKREPLAY_MOCK_PORT` 和 `TICKREPLAY_MOCK_CA`。模拟源须监听回环地址，证书包含 `localhost`。将公开证书放在动态用户可读的路径，例如 `/run/tickmock/ca.pem`。服务独享临时目录，不能读取宿主的 `/tmp` 或 `/var/tmp`。私钥留在模拟源。

需要在看板控制离线回放时，将 `TICKREPLAY_DATASETS` 指向动态用户可读的[登记表](../README.md#登记自己的离线材料)。可把静态只读样本和登记表放在受控的 `/etc/tickreplay/` 下。父目录也需要可遍历。不要把私人数据改为全局可读。未指定登记表时仍能采集。服务看不到主机临时目录，路径不可读时会报 `unreadable dataset registry` 并以 `78/CONFIG` 退出。

看板启动的 Linux 回放与故障子进程在读取数据前安装 [Landlock 规则](https://docs.kernel.org/userspace-api/landlock.html) 并开启 `NoNewPrivs`。需要支持 `LANDLOCK_ACCESS_FS_TRUNCATE` 的内核和头文件。子进程只向已连接的任务通道发送结果，禁止新开写句柄、创建、截断、删除和重命名文件。安装规则失败时，子任务退出并向日志报告原因，实时采集继续。用 `ctest --test-dir build -R test_isolation --output-on-failure` 检查当前机器。

隔离范围限于看板启动的 Linux 子进程。[Landlock 的权限范围](https://man7.org/linux/man-pages/man7/landlock.7.html)没有涵盖所有文件元数据操作，例如 `chmod`。独立运行的命令行工具仍使用调用者的系统权限。运行研究导出时使用仅可读历史、只可写独立结果目录的账户。

只有核实使用者与服务器地区、公开数据接收、留存、衍生计算和展示权限后，才可设置 `TICKREPLAY_MODE=authorized-binance`。启动器将检查 Debian 系统 CA 与时钟同步状态，并对两个公开行情域名做 DNS 预检。无需交易凭证。真实源的导出须另行核对授权。

确认配置和启动许可后运行 `sudo systemctl enable --now tickreplay.service`。看板仅监听 `127.0.0.1:8080`，可经 SSH 隧道访问。三标的分开录在 `/var/lib/tickreplay/capture/<批次>/<标的>`，服务对该录制根目录持有排他锁。

```sh
systemctl status tickreplay.service
journalctl -u tickreplay.service -o cat
curl -fsS http://127.0.0.1:8080/health
curl -fsS http://127.0.0.1:8080/metrics
```

- `alive` 仅说明进程存活。各标的单看 `connected`、`valid`、`recording`、`feature_ready`。持久化滞后 `persist_lag_ms` 为最后接收与最后连续确认记录的单调接收时间差。两路还未确认或积压超过 8,192 条时间记录时显示 `null`。
- `journalctl` 中的 `previous_tail` 按标的核查数字批次号最大的目录。采集进程持锁分配递增批次号，不依赖目录修改时间。历史疑似受损时对目标目录运行 `tickreplay inspect DIR` 进行完整核验，先保留原始文件。重启会另开批次，重新同步。
- 服务收到 SIGTERM 后撤销盘口并排空写盘，8 秒超时则尝试记录待核查范围并以 `124` 退出。systemd 在 15 秒后强制停止仍未退出的实例。异常退出等待 5 秒重启，每 60 秒最多启动 3 次。权限拒绝返回 77，预检配置错误返回 78，均停止自动重启。
- 日志队列最多 256 条、1 MiB。持续堵塞时可能丢日志，后续事件中的 `dropped_logs` 报告丢弃数量。正常退出最多等待日志 100 ms，写盘超时后最多再等日志 20 ms。即便缺少停机日志，重启也应检查 `previous_tail` 与录制目录。
- 默认保留所有旧分段。空间保护线暂设为 128 MiB，实际部署前按完整测量结果校准。需要停机时运行 `sudo systemctl stop tickreplay.service`。
