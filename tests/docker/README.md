# Docker 发布验收

脚本在同一台 Docker 主机创建两张临时网络、四个业务 MySQL、一个独立管理库、Manager、四个业务 Node 和一个专用 Relay。连接 A → D 的两端分别位于不同网络，只有 Manager 和 Relay 同时接入两张网络。业务数据、签发身份和密码仅写入私有临时目录。结束时删除本次创建的容器、数据卷和网络。

## 准备

- Python 3.12 或更新版本、Docker CLI、本地 Docker Engine。
- 与 Docker 主机架构一致的 Linux XDTS 可执行文件。用 `make all` 同时更新内嵌控制台和 `bin/xdts`。
- 混合版本验收提供一个支持当前部署包且不支持 `target-ordered-setl` 的旧版 Node 二进制。例如，用同样的构建命令从 `4c6245e` 的独立工作树生成二进制。
- 浏览器验收使用 Node.js、Playwright 和 Chromium。可把 Playwright 安装到仓库之外，再用 `--playwright-module` 指定绝对路径。

```sh
npm install --prefix /tmp/xdts-browser playwright
/tmp/xdts-browser/node_modules/.bin/playwright install chromium
```

## 执行

从仓库根目录运行。当前构建供 Manager、专用 Relay 和新版 Node 共用。默认在 B 上运行旧版 Node，同时验证双向和单向的混合版本。用 `--legacy-node c` 可单独验证旧版下游目标。脚本会核对实际协商能力和目标端 Load 顺序。

```sh
python3 -B tests/docker/release.py \
  --binary bin/xdts \
  --legacy-binary /path/to/old/xdts \
  --playwright-module /tmp/xdts-browser/node_modules/playwright \
  --report /tmp/xdts-release.json
```

默认 A、B 各准备 10,000 行，四条边先完成全量，再让 A、B 并行提交合计 1,000,000 行增量。A → D 使用一致性快照并在完成后自动启动增量。D 启用目标事务回执，A 声明支持一致性快照续传时，脚本核对 Manager 发出的命令已启用该能力。其余边使用分段全量。验证四个库按主键排序的完整 SHA-256，覆盖二进制、整数、精确 DECIMAL 和 JSON 字段。脚本在线将 A 的策略改为「仅用指定中继」，核对 A ↔ B 从直连切换到专用 Relay，验证 Relay 停机时 A ↔ B 暂停、B → C 继续，以及 Relay 恢复后两方向补齐数据。另外验证 Manager 停机期间继续同步，以及 SIGKILL 目标 Node 后恢复投递。浏览器连接实际 Manager，检查登录、管道、全量、节点与 P2P 页面和退出登录。

`--quick` 减少全量和增量数据规模，保留上述拓扑与故障注入。`--full-rows`、`--incremental-rows` 和 `--transaction-rows` 可调整数据量。默认使用 `mysql:8.0`、`mysql:9.7.4`、`mysql:8.4`、`mysql:8.0`，可用 `--mysql-image b=mysql:8.4` 等参数覆盖。报告记录实际 MySQL 版本与镜像 ID、两份可执行文件的 SHA-256、节点能力和各阶段校验结果。无 Chromium 时可以显式使用 `--skip-browser`，报告会标记跳过。

## Node 主备接管

```sh
python3 -B tests/docker/standby.py --binary bin/xdts --report /tmp/xdts-standby.json
```

演练为源端和目标端各启动一主一备，分别使用独立的共享 MySQL 状态库。共享库配置 `max_allowed_packet=128M`。同一 Node 的两个进程使用相同的已注册身份和 32 字节密钥，备机的本地目录仅含身份、密钥和配置。脚本暂停目标业务库，等待两条加密数据消息进入目标 Node 的持久 inbox，然后强杀两个主进程并删除各自的本地目录。目标备机在源备机保持暂停时应用在途数据，源备机接管后继续同步停机期间与接管后的写入。最终核对源端 GTID、两端数据摘要和目标表的触发器审计记录。
