# alist-sync

基于 AList 的数据同步备份工具，用于 AList 里挂载的目录单向备份到另一个存储。

工具只负责扫描目录、对比差异、调用 AList 接口提交复制任务并跟踪进度，实际的文件传输由 AList 完成。本地用 SQLite 记录已经备份过的文件和进行中的任务，后续只同步新增或有变动的文件，程序中断重启也能接着跟进之前的任务。

## 快速开始

需要一个已挂载源存储和目标存储的 AList 实例。

### 1. 下载二进制并准备配置

从 [GitHub Releases](https://github.com/mengskysama/alist-sync/releases) 下载对应系统的压缩包（内含 `alist-sync` 和 `config.example.yaml`）并解压：

```bash
tar -xzf alist-sync_*.tar.gz
cp config.example.yaml config.local.yaml
```

参考 [config.example.yaml](config.example.yaml) 修改 `config.local.yaml` 中的 `alist.url`、`source` 和 `destination`：`mount` 填 AList 里的挂载路径，`path` 填该挂载下的子目录。下面示例命令里的 `nas-photos` 是示例配置中的任务 ID。

### 2. 配置登录凭据

```bash
export ALIST_TOKEN='your-alist-token'
```

也可以设置 `ALIST_USERNAME` 和 `ALIST_PASSWORD` 登录；同时配置时优先使用 token。

### 3. 检查配置并试运行

先检查 AList 连接、认证和目录路径是否正常，再用 `dry_run` 试跑一次，看看预计会复制、建目录或删除哪些内容。试运行只会扫描对比，不会改动目标存储的文件（本次预览记录会写入本地数据库）。

```bash
./alist-sync check --config config.local.yaml --job nas-photos
./alist-sync dry_run --config config.local.yaml --job nas-photos
```

## 运行与查看状态

确认试运行结果无误后，用 `run_once` 执行一次同步（会覆盖目标目录里的同名文件）；用 `status` 查看最近 20 次运行记录和最多 200 条正在 AList 后台执行的复制任务：

```bash
./alist-sync run_once --config config.local.yaml --job nas-photos
./alist-sync status --config config.local.yaml --job nas-photos
```

需要定时自动备份时用 `run`。它会按各任务的 `cron` 定时表达式（按进程本地 / `TZ` 时区）串行执行已启用的任务。加上 `--job ID` 可只运行指定任务：

```bash
./alist-sync run --config config.local.yaml
```

同一个数据库同时只允许运行一个 `dry_run`、`run_once` 或 `run` 进程，避免并发冲突；`status` 可以随时查看。修改配置文件后需要重启进程生效。

## 常用配置

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `cron` | `0 */6 * * *` | `run` 模式下的 5 位 cron 定时表达式（分 时 日 月 周，按本地 / `TZ` 时区），例如 `0 10 * * 1` 表示每周一 10:00 |
| `compare` | `size_mtime` | 判断文件是否变化的依据：`size_mtime` 对比大小和修改时间，`mtime` 只看修改时间 |
| `min_age` | `0s` | 只同步修改时间早于指定时长的稳定文件，避免同步仍在下载或写入中的文件，支持 `30m`、`1h`、`1d` 等格式；`0s` 表示不限制 |
| `include` | 空 | 仅同步匹配的源目录相对路径，支持 `**` |
| `exclude` | 空 | 排除匹配的源目录相对路径，支持 `**`，优先级高于 `include`（如 `**/.*` 忽略隐藏文件和目录） |
| `delete_policy.mode` | `keep` | 源文件被删后的处理方式：`keep` 保留目标文件；`immediate` 再次确认后同步删除；`delayed` 延迟 `delay_days` 天后再次确认并删除（只删由本工具备份过去的文件） |
| `source.list_interval` | `10s` | 源端每次拉取目录列表后的等待时间，用来避免触发网盘限流；`0s` 表示不等待 |
| `destination.list_interval` | `5s` | 目标端每次拉取目录列表后的等待时间，用来避免触发网盘限流；`0s` 表示不等待 |
| `source.list_page_size` | `1000` | 源端目录请求的分页大小（传给 AList 的 `per_page`） |
| `destination.list_page_size` | `1000` | 目标端目录请求的分页大小（传给 AList 的 `per_page`） |
| `alist.concurrency` | `1` | 同时执行复制和删除的最大并发数 |
| `poll_interval` | `1s` | 查询 AList 任务进度的轮询间隔 |
| `max_attempts` | `3` | 复制失败后的最大重试次数 |

不要随意删除 `state.database` 指向的 SQLite 文件（默认 `./data/alist-sync.db`，相对路径以配置文件所在目录为准）。里面记录了已备份的文件和正在执行的 AList 任务 ID，程序中断重启后会靠它继续跟踪未完成的复制任务；如果某次复制或删除失败，下一轮运行时会自动重试。

## 输出与日志

运行日志输出到 stdout，加上 `--debug` 可查看更详细的调试日志。

命令执行结果的 JSON 输出到 stderr（`dry_run`、`run_once` 和 `run` 每跑完一轮输出一行 JSON Lines，方便脚本解析）。`dry_run` 和 `run_once` 的退出码：`0` 表示成功，`1` 表示失败，`2` 表示存在文件/目录冲突。

## 开发

需要 Go 1.25+：

```bash
go test ./...
go build -o bin/alist-sync ./cmd/alist-sync
```

- [项目架构](docs/000-项目架构.md)
- [单向同步实现方案](docs/001-单向同步实现方案.md)
