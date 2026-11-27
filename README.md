# Walk-go · 终端聊天室

基于 Go 的 TCP 终端聊天室，覆盖账号认证、房间广播、活跃度榜单、消息持久化与降级兜底。客户端是纯终端程序，服务端单进程常驻，依赖 MySQL 与 Redis。

- 传输层：自定义行协议（每行一条消息，单行上限 1 KB）
- 账号：bcrypt(cost=12) 存储密码，正则约束用户名
- 榜单：Redis ZSET 日榜 / 总榜，内存缓冲批量刷写
- 消息：Redis Stream 消费组 + 至少一次投递，Redis/MySQL 双重降级与本地 spool 兜底
- 工程化：`go:embed` 自动迁移、优雅停机、Docker Compose 一键编排

## 功能特性

| 模块 | 能力 |
|---|---|
| 账号 | 注册 / 登录、用户名 3–32 位字母数字下划线、密码 6–72 字节、单账号单终端在线 |
| 聊天 | 房间广播、昵称修改、超长行本地与服务端双重截断、`//` 前缀转义为普通文本 |
| 活跃度 | 有效消息 3 分、在线每分钟 1 分、每日首登 5 分，日上限 600 分 |
| 防刷 | 每分钟最多 20 条计分消息，60 秒内相同内容不计分 |
| 榜单 | 今日榜 `/top [n]`（上限 20）、我的今日/总榜名次 `/rank` |
| 在线状态 | Redis ZSET 记录最后心跳，90 秒窗口自动收敛离线 |
| 资料 | `/me` 查看昵称、签名、头像、累计消息与累计在线时长 |
| 持久化 | 消息异步落库；Redis → MySQL 直写 → 本地 spool 三级降级 |

## 架构

```
cmd/client ──TCP──> cmd/server
                    │
                    ├── transport/tcp   接入、会话、命令分发
                    ├── chat            广播 Hub、命令解析、文本渲染
                    ├── account         注册登录
                    ├── user            资料缓存、在线状态
                    ├── activity        计分与榜单
                    ├── mqueue          Redis Stream 生产/消费 + spool
                    ├── store/mysql     查询与自动迁移
                    ├── store/redis     连接门面与 key 规范
                    ├── lineproto       行协议读取与截断
                    ├── idgen           ULID
                    ├── term            Windows 终端适配
                    └── config          环境变量
```

消息写入链路：

```
会话读循环 ──入队──> Producer ──批量 XADD──> Redis Stream
                        │                       │
                        │ 失败降级               │ XREADGROUP
                        ├──> MySQL 直写          v
                        └──> 本地 spool      Consumer ──事务落库──> MySQL
                                                │
                                                └── 投递 ≥3 次 ──> 死信 DLQ
```

## 目录结构

```
.
├── cmd/
│   ├── server/          服务端装配入口（只做依赖装配与优雅停机）
│   └── client/          终端客户端
├── internal/
│   ├── transport/tcp/   TCP 监听、并发准入、会话生命周期、命令分发
│   ├── chat/            聊天 Hub、命令解析、榜单/资料文本渲染
│   ├── account/         注册、登录、凭证格式校验
│   ├── user/            用户资料缓存与在线状态
│   ├── activity/        计分规则、防刷判定、Redis 榜单
│   ├── mqueue/          Redis Stream 生产者、消费者、本地 spool
│   ├── store/mysql/     持久化与 go:embed 迁移（migrations/*.sql）
│   ├── store/redis/     Redis 连接门面与统一 key 构造
│   ├── lineproto/       客户端/服务端共用的行协议读取器
│   ├── idgen/           ULID 生成
│   ├── term/            终端适配（Windows / 其他平台）
│   └── config/          环境变量解析、默认值与校验
├── deploy/
│   ├── compose.yaml     MySQL + Redis + server 编排
│   └── docker/          服务端与客户端多阶段构建
├── docs/                设计与部署文档
└── go.mod
```

## 快速开始

### 环境要求

- Go 1.26.4+
- MySQL 8.0+（必需）
- Redis 7+（可选；缺失时自动降级，缓存/榜单停用，消息直写 MySQL）

### 方式一：Docker Compose

在仓库根目录创建 `deploy/.env`（不入库）：

```dotenv
DB_ROOT_PASSWORD=change-me-root
DB_PASSWORD=change-me-app
REDIS_PASSWORD=change-me-redis
```

启动：

```bash
docker compose -f deploy/compose.yaml up -d --build
docker compose -f deploy/compose.yaml ps
```

启动后服务端监听 `8000`，建表迁移会在首次启动时自动执行。查看日志：

```bash
docker compose -f deploy/compose.yaml logs -f server
```

> 仅支持单副本：不要 `--scale server=2`，两个副本的内存广播互不相通。

### 运行客户端

```bash
go build -o bin/client.exe ./cmd/client
./bin/client.exe                  # 默认连接 localhost:8000
```

指定服务端（PowerShell）：

```powershell
$env:CHAT_SERVER="127.0.0.1:8000"; .\bin\client.exe
```

容器内临时体验：

```bash
docker compose -f deploy/compose.yaml --profile client run --rm client
```

### 方式二：本地裸跑

1. 创建数据库 `chatroom`（字符集 `utf8mb4`），准备 Redis；
2. 设置连接串后启动服务端：

```bash
export CHAT_DB_DSN='chat:password@tcp(127.0.0.1:3306)/chatroom?charset=utf8mb4&parseTime=true&loc=Local'
export CHAT_REDIS_ADDR='127.0.0.1:6379'
export CHAT_REDIS_PASSWORD=''
go run ./cmd/server
```

3. 另开一个终端：

```bash
go run ./cmd/client
```

启动时按 `1` 登录、`2` 注册，登录后输入 `/help`。

## 客户端命令

| 命令 | 说明 |
|---|---|
| `/help` | 显示帮助 |
| `/top [n]` | 今日活跃榜前 n 名，默认 5，上限 20 |
| `/rank` | 我的今日榜与总榜名次 |
| `/me` | 我的资料 |
| `/nick <名字>` | 修改昵称，1–16 个字符 |
| `/quit` | 退出聊天室 |

以 `//` 开头的文本按普通消息发送（去掉一个 `/` 后广播）。

## 配置

服务端环境变量（默认值见 [internal/config/config.go](internal/config/config.go)）：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `CHAT_ADDR` | `:8000` | 监听地址 |
| `CHAT_DB_DSN` | 本地 `chatroom` 连接串 | 必须包含 `parseTime=true` |
| `CHAT_DB_MAX_OPEN` | `20` | 最大打开连接数 |
| `CHAT_DB_MAX_IDLE` | `10` | 最大空闲连接数 |
| `CHAT_REDIS_ADDR` | `127.0.0.1:6379` | Redis 地址 |
| `CHAT_REDIS_PASSWORD` | 空 | Redis 口令 |
| `CHAT_REDIS_DB` | `0` | 逻辑库编号 |
| `CHAT_REDIS_REQUIRED` | `false` | `true` 时 Redis 不可用即启动失败；`false` 时降级运行 |
| `CHAT_MAX_CLIENTS` | `100` | 最大并发连接数 |
| `CHAT_SESSION_IDLE` | `90s` | 读超时窗口，同时作为心跳判定 |
| `CHAT_RANK_FLUSH` | `500ms` | 榜单缓冲刷写间隔 |
| `CHAT_RANK_DAY_TTL` | `192h` | 日榜保留时长 |
| `CHAT_QUEUE_BATCH` | `200` | 单批 XADD / 落库条数 |
| `CHAT_QUEUE_MAXLEN` | `200000` | Stream 背压阈值（达到后阻塞生产，不裁剪） |
| `CHAT_QUEUE_SPOOL_DIR` | `data/spool` | 落盘兜底目录 |
| `CHAT_CACHE_TTL` | `30m` | 用户资料缓存时长 |
| `CHAT_SHUTDOWN_TIMEOUT` | `10s` | 停机排空预算 |

客户端变量：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `CHAT_SERVER` | `localhost:8000` | 服务端地址 |

## 消息队列与可靠性

实现集中在 [internal/mqueue](internal/mqueue)，生产端遵循“可慢不可丢”：

1. **入队阻塞**：通道容量 8192，满时阻塞会话读循环形成背压，不静默丢弃；
2. **批量写入**：满 200 条或每 100ms 用 pipeline 批量 `XADD`；
3. **降级**：`XADD` 连续失败 3 次切 MySQL 直写，仍失败则写本地 JSONL spool，下次启动重放；
4. **消费**：消费组 `XREADGROUP` 批量取消息，单个事务内写消息表、日聚合和用户累计计数，提交成功才 `XACK`；
5. **重投**：60 秒未确认的消息通过 `XAUTOCLAIM` 重新认领，投递 3 次仍失败转入死信 `chat:stream:msg:dlq`；
6. **幂等**：消息表 `uk_msg_id` 唯一索引 + `ON DUPLICATE KEY UPDATE`，重复投递不会重复插入。

Redis 不可用且 `CHAT_REDIS_REQUIRED=false` 时，缓存、榜单和队列消费者停用，消息由生产端直写 MySQL，服务仍可提供登录、聊天与历史落库。

> 已知限制：Stream 未做 `XTRIM`，`CHAT_QUEUE_MAXLEN` 统计的是历史累计长度，长期运行需要配合裁剪策略；用户累计计数在“事务已提交但 XACK 失败”时会因重投而重复累加。

## 数据库迁移

启动时自动执行 `internal/store/mysql/migrations/*.sql`，并把版本与 SHA-256 校验和记录在 `schema_migrations`。**已发布的迁移文件不可修改**，校验和不一致会直接拒绝启动；变更表结构请新增迁移文件。

| 表 | 用途 |
|---|---|
| `users` | 账号、昵称、头像、签名、状态与累计统计 |
| `user_activity_daily` | 按天聚合的消息数、在线秒数、首登奖励，`score` 为生成列 |
| `user_sessions` | 每次登录的会话记录与时长结算 |
| `messages` | 聊天消息事实表，`msg_id` 为幂等键 |
| `schema_migrations` | 迁移版本与校验和 |

## 开发

```bash
go build ./...
go test ./...
go vet ./...
```

测试覆盖了 Hub 并发广播、计分与榜单、命令解析、ULID、迁移执行、用户缓存和消息生产者。

## 部署

生产编排、虚拟机的端口转发、口令维护与验收步骤见 [docs/部署环境档案.md](docs/部署环境档案.md)。

设计背景与演进方案见 `docs/` 下的其余文档。
