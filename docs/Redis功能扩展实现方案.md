# Walk-go Redis 能力扩展实现方案

> 分析对象：`D:\后端\Walk-go`（HEAD `55f8399`，Go 1.26.4，约 1000 行 Go + 11 行 SQL）
> 目标：① Redis 活跃度排名 ② Redis 异步消息队列 ③ compose 补 redis 服务 ④ 用户资料 Redis 缓存
> 同时解决：数据库字段过少（users 只有 4 个业务字段，无消息/排行/会话表）、以及让上述功能成立必须先补的工程缺口
> 结论：新增 1 个基础设施（Redis）、5 个领域包（config/user/activity/mqueue/store/redis）、4 张表、20+ 个文件；分 6 个阶段推进，每阶段都能 `go build` + `go test` + `docker compose up` 独立验收。

---

## 决策记录（已确认，2026-11-10）

| 编号 | 决策 | 落到方案里的具体约束 |
|---|---|---|
| **D1** | **接受单副本部署**，不做多实例广播 | `Hub` 保持进程内；不实现 Redis Pub/Sub 扇出，只在广播处留 `Broadcaster` 接口占位；README 与 compose 注释明确"不要 `--scale server=2`"；风险表按"单副本"口径评估 |
| **D2** | **计分权重冻结**：消息 +3 / 在线每分钟 +1 / 每日首登 +5，单日消息分上限 600 | 权重写成 `activity/score.go` 常量，同时写进 `user_activity_daily` 生成列；改权重必须"改常量 + 新增迁移 + 重算历史"，见 4.1 末段 |
| **D3** | **消息链路"可慢不可丢"** | 生产端**阻塞入队**而非丢弃；Redis 不可用改**直写 MySQL**；停机时**排空或落盘重放**；删除 `CHAT_QUEUE_MODE` 这种"可以打开丢弃"的开关；Stream 不做 `MAXLEN` 自动裁剪，改为按 `XLEN` 背压 |

这三条不是默认值，而是**约束**。后续实现如果与它们冲突（比如为了低延迟在 channel 满时丢消息），以本节为准；正文中任何与此冲突的表述，均以本节为最终口径。

---

## 一、现状分析

### 1.1 代码结构

```
Walk-go/                              ← 仓库根 == Go 模块根（module walk-go）
├── cmd/server/main.go                ← 装配：DSN → store/mysql → chat.Hub → tcp.Server
├── cmd/client/client.go              ← 拨号重试、读写协程、信号处理、本地 /quit
├── internal/
│   ├── account/account.go            ← Register/Login（bcrypt）+ 格式校验，直接持 *sql.DB
│   ├── chat/hub.go                   ← 纯内存 Hub：网名注册表 + 单协程广播循环
│   ├── chat/hub_test.go              ← -race 并发测试（唯一的测试）
│   ├── lineproto/reader.go           ← 行协议 + 超长截断排空
│   ├── store/mysql/mysql.go          ← 连接池、探活退避、执行内嵌 001_users.sql
│   ├── store/mysql/migrations/001_users.sql
│   └── term/term_{windows,other}.go  ← Windows ANSI 开关
└── deploy/{compose.yaml,.env,docker/Dockerfile.*}
```

单连接的数据流是：

```
client ──行文本──▶ lineproto.Reader ──▶ tcp.Server.handleConn
                                          │
                        ┌─────────────────┼──────────────────┐
                        ▼                 ▼                  ▼
                 account.Login      Hub.RegisterName    Hub.Broadcast
                   (MySQL)            (内存 map)          (mchan)
                                                            │ Hub.Run 单协程串行排版
                                                            ▼
                                                  每个 Client channel
                                                            ▼
                                                     clientWriter → TCP
```

一句话概括：**认证有持久化，聊天没有持久化；在线状态只在一个进程的内存里；MySQL 只被当成"登录校验表"用。**

### 1.2 数据模型盘点：字段确实太少

`migrations/001_users.sql` 全部内容：

| 列 | 类型 | 说明 |
|---|---|---|
| id | BIGINT UNSIGNED | 自增主键 |
| username | VARCHAR(32) | 唯一索引 `uk_username`，utf8mb4_bin |
| password_hash | VARCHAR(72) | bcrypt |
| created_at / updated_at | TIMESTAMP | 审计 |

问题不在于"列少"，而在于**整个模型只有"账号"这一个实体**：

| 应有的实体 | 现状 | 后果 |
|---|---|---|
| 用户资料（昵称/头像/签名/状态） | 只有 username | 排行榜只能显示登录名；无法禁言/封禁；无法改昵称 |
| 消息（chat history） | **没有表** | 服务重启、客户端掉线即永久丢失；无法回溯、无法审计 |
| 活跃度（按天聚合） | **没有表** | 排名只能全内存，Redis 丢了就没了 |
| 会话/在线时长 | **没有表** | 算不出"在线时长"这一项分数，登录日志也没有 |
| 房间/会话（多房间） | 无模型，硬编码单房间 | 后续扩展要改协议和 Hub |

同时 `mysql.go:64` 只是每次启动 `Exec(createUsersTable)`——**没有版本表、没有迁移顺序、没有校验和**。加一个字段就得手工进容器改库，或者删卷重建。

### 1.3 功能缺口与代码级缺陷

按"能不能支撑新功能"排序，逐条对应到代码位置：

| # | 缺陷 | 位置 | 对新增功能的影响 |
|---|---|---|---|
| 1 | 消息只广播、不落库 | `chat/hub.go:107-137` | 异步队列没有"消费目标"；历史消息永远为空 |
| 2 | 慢客户端静默丢消息，只打日志 | `chat/hub.go:124-130` | 有了落库后才能说"丢的是推送，不是数据"——必须先有队列 |
| 3 | **没有命令层**：服务端把所有行都当聊天内容；`/quit` 由客户端本地拦截 | `transport/tcp/server.go:112-126`、`cmd/client/client.go:115` | `/top`、`/rank`、`/me` 无处解析 |
| 4 | 无在线状态、无心跳、无读超时 | `transport/tcp/server.go:72` | 排名里的"在线时长"无数据源；半开连接白占 `MaxClients` 名额 |
| 5 | 显示名 == 登录名 | `transport/tcp/server.go:99,107` | 加昵称后 Hub 的 `names` 注册表语义会错（同一 id 换昵称会被当成新名字） |
| 6 | 迁移不可演进 | `store/mysql/mysql.go:64` | 加列/加表没有正式通道 |
| 7 | 无优雅停机：`log.Fatal` + 无信号处理 | `cmd/server/main.go:41` | 队列消费者/批量写缓冲会在 SIGTERM 时丢最后一批 |
| 8 | 配置散落在各 `os.Getenv` | `main.go:16,28`；`client.go:19` | 再加 Redis 四个参数会继续扩散 |
| 9 | `account.Service` 直接依赖 `*sql.DB` | `account/account.go:44-50` | 无法插缓存、无法单测 |
| 10 | 协议上限不一致：客户端 4096、服务端 1024 | `client.go:99` vs `server.go:87` | 客户端以为发出去了，服务端已截断 |
| 11 | 无频率控制 | 全局 | 排名一旦上线，刷屏即刷榜 |
| 12 | Hub 是单实例内存态 | `chat/hub.go:34-41` | 扩到 2 个 server 副本时广播失效（**决策 D1：接受单副本**，限制写进 README 与 compose 注释） |
| 13 | 无 README / Makefile / 协议文档 | 仓库根 | 新增 6 个环境变量后没人知道怎么起 |

**结论：新功能不是"往 Hub 里塞几行 Redis 调用"，而是要先补 3 张表 + 命令层 + 优雅停机 + 迁移器，否则排名和队列都没有可靠的输入输出。**

---

## 二、总体设计

### 2.1 目标结构

```
Walk-go/
├── cmd/
│   ├── server/main.go                ← 只做装配 + 优雅停机
│   └── client/main.go                ← 加 /help 提示，其余不动
├── internal/
│   ├── config/config.go              ← 新增：全部环境变量的唯一入口 + 默认值 + 校验
│   ├── account/                      ← 保持：注册/登录（登录仍直连 MySQL）
│   ├── user/service.go               ← 新增：资料读写 + Redis 缓存（cache-aside）
│   ├── user/cache.go                 ← 新增：缓存编解码、空值缓存、singleflight
│   ├── activity/ranker.go            ← 新增：ZINCRBY 批量缓冲 + 榜单查询
│   ├── activity/board.go             ← 新增：日榜/周榜/总榜的 key 与合并
│   ├── activity/score.go             ← 新增：计分规则（纯函数，易测）
│   ├── mqueue/producer.go            ← 新增：阻塞入队（背压）+ 批量 XADD + 直写兜底
│   ├── mqueue/spool.go               ← 新增：停机落盘与启动重放
│   ├── mqueue/consumer.go            ← 新增：消费组 + PEL 认领 + 幂等落库
│   ├── mqueue/message.go             ← 新增：消息结构与 msg_id
│   ├── chat/hub.go                   ← 修改：注册键由 name 改为 userID；Message 带 ID/Kind/At
│   ├── chat/command.go               ← 新增：纯文本 → 命令结构（零 IO，可单测）
│   ├── chat/render.go                ← 新增：榜单/资料的多行视图拼装
│   ├── store/mysql/
│   │   ├── migrate.go                ← 新增：schema_migrations 版本表 + 校验和
│   │   ├── user.go                   ← 新增：users 读写（含资料、计数、登录时间）
│   │   ├── message.go                ← 新增：批量插入（幂等）
│   │   ├── activity.go               ← 新增：user_activity_daily upsert
│   │   ├── session.go                ← 新增：user_sessions 开/关
│   │   └── migrations/002..005_*.sql ← 新增
│   ├── store/redis/client.go         ← 新增：连接池、探活退避、健康检查
│   ├── store/redis/keys.go           ← 新增：全部 key 的唯一构造点
│   ├── transport/tcp/commands.go     ← 新增：/help /top /rank /me /nick 分发
│   └── transport/tcp/session.go      ← 新增：在线心跳、时长累计、退出结算
├── deploy/
│   ├── compose.yaml                  ← 修改：加 redis 服务 + 依赖 + 卷 + healthcheck
│   ├── .env / .env.example           ← 修改：加 REDIS_PASSWORD
│   └── redis/redis.conf              ← 新增（可选）：静态配置，口令仍走环境变量
├── docs/protocol.md                  ← 新增：行协议 + 命令语法
├── Makefile、README.md               ← 新增：三条命令跑起来
└── go.mod                            ← 加 github.com/redis/go-redis/v9、golang.org/x/sync
```

刻意不做的事（与现有 `docs/项目目录优化方案.md` 第七节口径一致）：不引入 ORM、不拆微服务、不做 `pkg/`、不引入 Kafka/RabbitMQ（Redis Stream 足够）、**不做多实例广播（决策 D1，单副本）**——`Broadcaster` 只留接口不留实现。

### 2.2 依赖方向（必须保持单向）

```
cmd/server ──┬─→ internal/config
             ├─→ internal/chat                （零依赖，纯内存）
             ├─→ internal/account ─→ internal/store/mysql
             ├─→ internal/user    ─→ internal/store/{mysql,redis}
             ├─→ internal/activity─→ internal/store/redis
             ├─→ internal/mqueue  ─→ internal/store/{redis,mysql}
             └─→ internal/transport/tcp ─→ {chat, account, user, activity, lineproto}
```

两条硬规则：

1. **接口由消费方定义。** `activity` 需要"按 id 批量取资料"，就自己声明 `type ProfileSource interface{ Profiles(ctx, []uint64) (map[uint64]Profile, error) }`，由 `cmd/server` 传 `*user.Service` 进去；反之 `user` 不许 import `activity`。
2. **`internal/chat` 继续不 import 任何本项目包**，命令解析也放在 chat 里（纯函数），这样 `/top` 的参数解析能用毫秒级单测跑完。

### 2.3 Redis Key 空间

统一前缀 `chat:`，单 DB（默认 0），靠 key 区分用途；**不按 DB 分库**——跨 DB 无法用 pipeline/事务，收益小于复杂度。

| Key | 类型 | TTL | 写入方 | 用途 |
|---|---|---|---|---|
| `chat:rank:day:{2026-11-07}` | ZSET | 8d | Ranker | 日榜，member=userID，score=当日活跃分 |
| `chat:rank:all` | ZSET | 永久 | Ranker | 总榜 |
| `chat:rank:week:{2026-W45}` | ZSET | 10m | 读路径按需 `ZUNIONSTORE` | 周榜（7 个日榜求和，不单独维护） |
| `chat:rank:rebuilt` | STRING | 60s | 启动自检 | 防止多副本同时重建总榜 |
| `chat:user:{id}` | HASH | 30m + 0~5m 抖动 | user.Service | 资料缓存（不含 password_hash） |
| `chat:user:name:{username}` | STRING | 30m | user.Service | 用户名 → id，省一次 MySQL 查询 |
| `chat:user:miss:{id}` | STRING | 60s | user.Service | 空值缓存，防穿透 |
| `chat:online` | ZSET | 持续清理 | Presence | 在线集合，score=最后心跳 unix 秒；`ZREMRANGEBYSCORE` 自愈 |
| `chat:login:daily:{id}:{day}` | STRING | 26h | Ranker | 每日首登加分去重 |
| `chat:stream:msg` | STREAM | 无 TTL | Producer | 消息持久化队列；`XLEN` 达阈值（默认 20 万）即让生产端阻塞，**不裁剪** |
| `chat:stream:msg:dlq` | STREAM | 永久 | Consumer | 重试超限的死信 |
| `chat:offline:{id}` | LIST | 7d | Hub/Consumer | 离线消息，`LTRIM 0 99` 限长 |
| `chat:rl:{id}:{minute}` | STRING | 2m | 会话层 | 每分钟消息计数（防刷） |
| `chat:rl:dup:{id}:{sha1(content)}` | STRING | 60s | 会话层 | 相同内容去重（防刷分） |

所有 key **只在 `internal/store/redis/keys.go` 里拼**，禁止业务代码出现字符串字面量——改命名时一处生效。

### 2.4 一致性边界与降级原则

这是整个方案的地基，先定四条：

1. **MySQL 是事实源，Redis 是加速与实时视图。** 消息、资料、活跃度明细必须最终落 MySQL；Redis 挂了不能丢"已确认发送"的消息。
2. **实时榜的唯一事实源是 Redis ZSET。** 展示走 Redis（毫秒级），MySQL `user_activity_daily` 负责审计与重建，允许最多 1 分钟延迟。
3. **降级必须显式配置，不能静默。** `CHAT_REDIS_REQUIRED=true`（compose 默认）时 Redis 连不上直接启动失败；`false` 时进入降级：缓存 no-op、排名 no-op、队列改为同步直写 MySQL，并在启动日志里显著告警。
4. **消息链路"可慢不可丢"（决策 D3）。** 慢是唯一允许的降级形态：入队阻塞把压力传回上游、Redis 不可用时直写 MySQL、停机时排空或落盘。任何"满了就丢一条"的实现都算缺陷，不是取舍。

---

## 三、数据模型扩展（MySQL）

### 3.1 迁移器改造（先做，否则后面加不了列）

现状是"每次启动跑一遍 `CREATE TABLE IF NOT EXISTS`"。改成版本化迁移：

```go
// internal/store/mysql/migrate.go
//go:embed migrations/*.sql
var migrationFS embed.FS

const schemaMigrationsDDL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
  version    INT UNSIGNED NOT NULL,
  name       VARCHAR(128) NOT NULL,
  checksum   CHAR(64)     NOT NULL,
  applied_at TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;`

// Migrate 按文件名前缀升序执行未应用的迁移。
// 已应用的文件只要 checksum 变化就报错——历史迁移是只读的，禁止"改了再跑一遍"。
func Migrate(ctx context.Context, db *sql.DB) error
```

要点（都是踩过的坑）：

- **MySQL 的 DDL 会隐式提交**，不能把"执行 SQL"和"记录版本"包在同一个事务里。做法：执行成功后立刻 `INSERT schema_migrations`；失败则整个文件作废，靠人工判断是否已部分生效（迁移文件里只放一条语句，把这个风险降到最低）。
- **MySQL 8 不支持 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`**，所以不要试图写幂等 ALTER，靠版本表保证只跑一次。
- **兼容既有库**：`001` 本身是 `CREATE TABLE IF NOT EXISTS`，重跑安全；首次升级时它会被记为 version 1。
- 每个迁移文件只放**一条** DDL，文件头注释写清"回滚 SQL"（手动执行，不做自动 down）。

### 3.2 `002_users_profile.sql`：把"账号"扩成"用户"

```sql
-- 把账号表扩展为可展示、可统计的用户资料表。回滚：
-- ALTER TABLE users DROP COLUMN nickname, DROP COLUMN avatar_url, DROP COLUMN bio,
--   DROP COLUMN status, DROP COLUMN total_messages, DROP COLUMN total_online_seconds,
--   DROP COLUMN last_login_at, DROP COLUMN last_seen_at;
ALTER TABLE users
  ADD COLUMN nickname            VARCHAR(32)      NOT NULL DEFAULT '' COMMENT '展示名，空则回退 username' AFTER username,
  ADD COLUMN avatar_url          VARCHAR(255)     NOT NULL DEFAULT '' COMMENT '头像地址' AFTER nickname,
  ADD COLUMN bio                 VARCHAR(200)     NOT NULL DEFAULT '' COMMENT '个性签名' AFTER avatar_url,
  ADD COLUMN status              TINYINT UNSIGNED NOT NULL DEFAULT 0  COMMENT '0正常 1禁言 2封禁' AFTER bio,
  ADD COLUMN total_messages      BIGINT UNSIGNED  NOT NULL DEFAULT 0  COMMENT '累计有效消息数' AFTER status,
  ADD COLUMN total_online_seconds BIGINT UNSIGNED NOT NULL DEFAULT 0  COMMENT '累计在线秒数' AFTER total_messages,
  ADD COLUMN last_login_at       DATETIME         NULL COMMENT '最近登录' AFTER total_online_seconds,
  ADD COLUMN last_seen_at        DATETIME         NULL COMMENT '最近活跃' AFTER last_login_at;

-- 存量用户回填展示名，避免排行榜里一排空字符串。
UPDATE users SET nickname = username WHERE nickname = '';
```

为什么是这几列：

| 列 | 服务的功能 | 不做的代价 |
|---|---|---|
| nickname | 排行榜/欢迎语展示 | 只能显示登录名，改名等于换账号 |
| avatar_url | 终端/后续 Web 端展示 | 头像无处存 |
| bio | `/me` 输出 | `/me` 只有三行 |
| status | 禁言/封禁（防刷榜的最终手段） | 只能靠限流，恶劣用户无法处置 |
| total_messages / total_online_seconds | 总榜重建、个人主页 | Redis 丢数据后无法重建排名 |
| last_login_at / last_seen_at | "活跃"判定、审计 | 无法回答"这个用户多久没来了" |

### 3.3 `003_messages.sql`：聊天记录

```sql
-- 聊天消息事实表。msg_id 由服务端生成并作为幂等键（队列至少一次投递的兜底）。
CREATE TABLE IF NOT EXISTS messages (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  msg_id      CHAR(26)        NOT NULL COMMENT 'ULID，时间有序，全局唯一',
  sender_id   BIGINT UNSIGNED NOT NULL,
  sender_name VARCHAR(32)     NOT NULL COMMENT '发送时的昵称快照，避免展示时 join',
  content     VARCHAR(1024)   NOT NULL,
  kind        TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '0聊天 1系统 2离线补发',
  created_at  DATETIME(3)     NOT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_msg_id (msg_id),
  KEY idx_created (created_at),
  KEY idx_sender_created (sender_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

- `uk_msg_id` 是重复消费的最终防线，消费端用 `INSERT ... ON DUPLICATE KEY UPDATE msg_id = msg_id`。
- `sender_name` 存快照：用户改昵称后历史消息仍显示当时的名字，也免掉历史列表 join。
- **协议上限对齐**：内容列 `VARCHAR(1024)`（字符），行协议缓冲统一为 1024 字节（见 6.6 附带修复）。

### 3.4 `004_user_activity_daily.sql`：活跃度日聚合

```sql
-- 按天聚合的活跃度明细，用于日榜审计与总榜重建。
CREATE TABLE IF NOT EXISTS user_activity_daily (
  user_id        BIGINT UNSIGNED NOT NULL,
  day            DATE            NOT NULL,
  messages       INT UNSIGNED    NOT NULL DEFAULT 0,
  online_seconds INT UNSIGNED    NOT NULL DEFAULT 0,
  login_bonus    TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '当日首登次数(0/1)',
  -- 分数由组成项推导，杜绝"Redis 算了 100、MySQL 记成 97"的漂移。
  score          INT UNSIGNED GENERATED ALWAYS AS
                 (messages * 3 + online_seconds DIV 60 + login_bonus * 5) STORED,
  PRIMARY KEY (user_id, day),
  KEY idx_day_score (day, score)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

用**生成列**而不是冗余列，是一处刻意的取舍：分数只由三个计数器决定，写错权重时改生成表达式 + 重建即可，不会出现历史数据分叉。代价是改权重需要一次 `ALTER`（表小，可接受）。

### 3.5 `005_user_sessions.sql`：会话与在线时长

```sql
-- 每次登录一条会话，退出时结算时长。在线时长由此表推导，并异步累加到 users.total_online_seconds。
CREATE TABLE IF NOT EXISTS user_sessions (
  id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  user_id      BIGINT UNSIGNED NOT NULL,
  login_at     DATETIME        NOT NULL,
  logout_at    DATETIME        NULL,
  duration_sec INT UNSIGNED    NOT NULL DEFAULT 0,
  client_ip    VARCHAR(45)     NOT NULL DEFAULT '' COMMENT '兼容 IPv6',
  close_reason TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '0正常退出 1网络断开 2被顶下线 3服务停机',
  PRIMARY KEY (id),
  KEY idx_user_login (user_id, login_at),
  KEY idx_open (logout_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

这张表同时解决一个现存缺陷：**服务重启后上一次的会话永远不关闭**。启动时执行一次 `UPDATE user_sessions SET logout_at = NOW(), close_reason = 3 WHERE logout_at IS NULL` 即可收敛。

### 3.6 兼容性与回滚

- 新增列全部带默认值（`NOT NULL DEFAULT`），`ALTER` 不会因"非空且无默认"失败；`AFTER` 只影响列顺序。MySQL 8.0.29+ 支持任意位置 `ALGORITHM=INSTANT`，8.0.12~8.0.28 下带 `AFTER` 会重建表——本项目 `users` 规模下无感知。
- 旧代码路径 `INSERT INTO users (username, password_hash)` 仍可运行（其余列取默认），所以**迁移可以先上线、代码后改**。
- 回滚按迁移文件头的注释手工执行；`messages` / `user_activity_daily` / `user_sessions` 是新增表，`DROP TABLE` 即回滚。

---

## 四、功能一：Redis 活跃度排名

### 4.1 计分规则（先定规则，再谈实现）

| 行为 | 分数 | 采集点 | 约束 |
|---|---|---|---|
| 发送一条有效消息 | +3 | 会话读取循环 | 每分钟最多计 20 条；60s 内相同内容只计 1 次；单日上限 600 分 |
| 在线时长 | +1 / 分钟 | 60s 心跳定时器 | 断线即停，不补记 |
| 每日首次登录 | +5 | 登录成功 | `SETNX chat:login:daily:{id}:{day}` 去重 |

榜单三个维度：**今日**（默认）、**总榜**、**本周**（读时由 7 个日榜 `ZUNIONSTORE` 合并，不单独维护）。

分数一律用 `int64` 累加，写入 ZSET 时转 `float64`：2^53 以内整数在 float64 中精确，单用户单日上限 600 + 在线 1440，永远不可能溢出。

以上权重按 **决策 D2 冻结**为常量（`activity/score.go`）：`ScorePerMessage = 3`、`ScorePerOnlineMinute = 1`、`ScorePerLogin = 5`、`DailyScoreCap = 600`。注意 `004_user_activity_daily.sql` 的生成列把这几个数字**写进了 DDL**——改权重必须"改常量 + 新增迁移 + 按新权重重算历史"三件事一起做，只改一边会让 Redis 实时榜与 MySQL 审计值长期分叉，而日终快照的 5% 偏差告警会一直响。

### 4.2 关键命令

| 场景 | 命令 |
|---|---|
| 加分 | `ZINCRBY chat:rank:day:{d} delta {uid}`、`ZINCRBY chat:rank:all delta {uid}`（同一条 pipeline） |
| 日榜 TOP N | `ZREVRANGE chat:rank:day:{d} 0 N-1 WITHSCORES` |
| 我的名次 | `ZREVRANK chat:rank:day:{d} {uid}`（0 基，`redis.Nil` 表示未上榜）+ `ZSCORE` |
| 周榜 | `ZUNIONSTORE chat:rank:week:{w} 7 chat:rank:day:{d1..d7} AGGREGATE SUM` + `EXPIRE 600` |
| 在线人数 | `ZREMRANGEBYSCORE chat:online -inf {now-90}` → `ZCARD chat:online` |
| 总榜重建 | `ZCARD chat:rank:all == 0` → 从 MySQL 聚合 → `ZADD` 分批 500 |

### 4.3 写入路径：内存缓冲 + pipeline

不能每条消息都打一次 Redis（100 人在线时 QPS 放大 3 倍且抖动）。设计成"内存聚合 + 定时批量"：

```
会话读循环 ──AddScore(uid, +3)──▶ map[uid]int64（加锁，纳秒级；键是 userID，条目数 ≤ 在线人数）
                                        │  每 500ms tick（停机时再补一次）
                                        ▼
                              pipeline: 日榜 + 总榜各一次 ZINCRBY
                                        │  失败
                                        ▼
                              保留增量 + 指数退避重试（≤5s），永不丢弃（决策 D3）
```

**为什么这里不需要"溢出丢弃"**：缓冲以 userID 为键，条目上限就是在线人数（`CHAT_MAX_CLIENTS`=100），天然有界；即使 Redis 宕机 10 分钟，最多也只有 100 条增量在内存里，占用可忽略。

查询路径**不读这个 buffer**，容忍最多 500ms 滞后；Redis 持续不可用时 `/top` 明确回"排名服务暂不可用"，而不是展示一排 0 分。这是显式取舍：实时性 0.5s 内，换掉每条消息一次网络往返；可用性上"不显示"优于"显示错的"。

```go
// internal/activity/ranker.go（骨架）
type Ranker struct {
    rdb    redis.UniversalClient
    dayTTL time.Duration

    mu  sync.Mutex
    buf map[uint64]int64 // 待刷新的增量；键为 userID，条目数 ≤ 在线人数
}

func (r *Ranker) AddScore(uid uint64, delta int64)   // 只写内存，永不阻塞会话
func (r *Ranker) Run(ctx context.Context)            // ticker 500ms → flush；失败保留并退避重试
func (r *Ranker) flush(ctx context.Context) error    // pipeline 写日榜+总榜；成功才清空增量
func (r *Ranker) Top(ctx context.Context, b Board, n int) ([]Entry, error)
func (r *Ranker) MyRank(ctx context.Context, b Board, uid uint64) (rank, score int64, err error)
```

停机时 `flush` 失败不致命：当日分数可由 `user_activity_daily` 推导，日终快照（4.5）会校正 Redis 与 MySQL 的偏差，无需为排名做落盘重放。

### 4.4 读取与展示：一次批量补全资料

`/top` 的完整链路：

```
ZRevRangeWithScores(..., 0, n-1)
   └─▶ ids []uint64
        └─▶ user.Service.Profiles(ctx, ids)   ← 优先 Redis HASH，未命中批量查 MySQL
             └─▶ 拼装视图（名次、昵称、分数、在线标记）
```

在线标记用一次 `ZMSCORE chat:online ids...`（Redis 6.2+）批量取回，**禁止在循环里逐条 `ZSCORE`**。

输出示例（多行文本，客户端 `fmt.Fprintln` 原样打印）：

```
=========== 活跃度排行榜 · 今日 ===========
  1. 小明        1280 分   [在线]
  2. alice        940 分
  3. 张三         870 分
==========================================
你目前第 4 名，今日 860 分，再发 7 条消息可超越第 3 名
```

并列名次处理：ZSET 按 `(score, member)` 排序，同分时按 userID 升序，名次即 `ZREVRANK+1`，**不做"同分同名次"**（实现简单且稳定，文档里写清）。

### 4.5 落库、重建与跨天

- **落库**：队列消费者按消息事件累加 `user_activity_daily.messages`；在线时长退出结算时 `INSERT ... ON DUPLICATE KEY UPDATE online_seconds = online_seconds + ?`。分数由生成列自动推导。
- **跨天**：key 里带日期，新的一天写新 key，旧的靠 TTL 自然淘汰（8 天）。
- **重建**：服务启动时若 `ZCARD chat:rank:all == 0`，用 `SETNX chat:rank:rebuilt 1 EX 60` 抢锁，再从 MySQL 聚合 `SUM(score) GROUP BY user_id` 分批 `ZADD`，避免 Redis 被 flush 后总榜永久空白。
- **每日快照**（可选，阶段 5）：00:10 把当日 ZSET 落一份到 `user_activity_daily` 做校验，发现 Redis 与 MySQL 偏差超 5% 就告警。

### 4.6 防刷（排名功能不带这个就是给攻击者递刀）

1. 每分钟计数 `chat:rl:{uid}:{minute}`（`INCR` + `EXPIRE 120`），超过 20 条只广播、不计分，并回一行提示。
2. 60s 内相同内容 `SETNX chat:rl:dup:{uid}:{sha1}`，重复只计 1 次。
3. 单日上限 600 分（在线 + 登录分不计入上限）。
4. 拉黑手段：`users.status` 为禁言/封禁时，会话层直接拒绝发言（登录时缓存进内存）。

### 4.7 协议扩展

```
/top [n]      默认 5，上限 20
/rank         我的今日/总榜名次
/me           我的资料（走缓存）
/nick <名字>  改昵称（校验 1-16 字符，更新 DB + 删缓存 + 系统广播）
/help         命令列表
```

未知命令回 `系统提示: 未知命令，输入 /help 查看可用命令`，**不把以 `/` 开头的文本当聊天内容**（歧义由 `//` 转义解决，见附录 A.2）。

---

## 五、功能二：Redis 异步消息队列

### 5.1 选型

| 方案 | 结论 | 理由 |
|---|---|---|
| List + `BRPOPLPUSH` | 否 | 无消费组、无 ACK、无 PEL，重复/丢失都难处理 |
| **Stream + Consumer Group** | **采用** | 原生 ACK + PEL + `XAUTOCLAIM`，Redis 5+ 内置，零额外组件 |
| Pub/Sub | 否（仅用于扩展） | 不持久化，掉线即丢，只能做"多实例广播" |
| Kafka / RabbitMQ | 否 | 单机聊天室，多一个中间件就是多一个故障域 |

### 5.2 链路

```
会话读循环
   │ 1. 校验（长度/频率/去重）2. 计分 3. 生成 msg_id
   ▼
Producer.Enqueue(ctx, msg)   ← 有界 channel(8192)；满则阻塞（背压，见 5.4）
   │ 入队成功后才广播：保证"用户看到的"一定"已进入持久化通道"
   ├──────────────▶ Hub.Broadcast（纯内存，不经过 Redis）→ 各在线客户端
   ▼
run(): 批量 200 条 / 100ms，pipeline XADD
   ▼
chat:stream:msg
   │ XREADGROUP chat-persist consumer-{host}-{pid} COUNT 200 BLOCK 2s
   ▼
Consumer.handle(batch)
   ├─ 事务批量 INSERT messages（ON DUPLICATE KEY UPDATE 幂等）
   ├─ UPDATE user_activity_daily / users 计数器
   ├─ XACK（成功才 ACK）
   └─ 失败：不 ACK，留 PEL；XAUTOCLAIM(minIdle 60s) 重投；投递 3 次进 DLQ
```

两处顺序是刻意的：

1. **先入队、后广播**：入队只是往本地有界 channel 投递（纳秒级，不等 Redis），正常路径不增加延迟；而一旦队列满，阻塞发生在广播之前——不会出现"用户看到了、库里却没有"的消息。
2. **广播不经过 Redis**：Redis 抖动通常只表现为"变慢"而不是"消息消失"；当积压达到阈值，背压按 D3 主动让会话慢下来，这是设计目标而非故障。

### 5.3 消息体

```
XADD chat:stream:msg * \
  v 1 msg_id 01JB... uid 42 uname 小明 content "你好" kind 0 ts 1762500000123 room lobby
```

**刻意不加 `MAXLEN`**：`MAXLEN` 是"静默丢最老的消息"，与决策 D3 冲突。长度控制改由生产端按 `XLEN` 做背压（5.4）。

- `msg_id`：26 位 ULID（48 位毫秒时间 + 80 位随机，Crockford Base32）。不引入第三方库，`internal/idgen` 约 50 行标准库实现；时间有序，利于按 id 排序与分页。
- `ts` 用毫秒时间戳，`created_at` 落库时由 `ts` 还原，**不用 `NOW()`**——否则积压消息的时间会被写成消费时间。

### 5.4 生产端：阻塞背压（可慢不可丢）

```go
// internal/mqueue/producer.go（骨架）
type Producer struct {
    rdb      *redis.Client
    stream   string
    in       chan Event      // 有界 8192；满即阻塞调用方，绝不丢弃
    fallback Sink            // 直写 MySQL（接口由本包定义），Redis 不可用时接管
    spool    *Spool          // 停机兜底落盘（5.7）
    stalled  atomic.Uint64   // 阻塞次数，配合最长阻塞时长做观测
}

// Enqueue 阻塞直到入队成功或 ctx 取消；没有任何"已丢弃"返回值。
func (p *Producer) Enqueue(ctx context.Context, ev Event) error
func (p *Producer) run(ctx context.Context)         // 批量 200/100ms → XADD；失败切 fallback 并持续探活
func (p *Producer) Close(ctx context.Context) error // 关入队 → 排空 → 刷最后一批 → 必要时落盘
```

入队实现（阻塞 + 周期性提示，不丢消息）：

```go
func (p *Producer) Enqueue(ctx context.Context, ev Event) error {
    for {
        select {
        case p.in <- ev:
            return nil
        case <-time.After(30 * time.Second):
            p.stalled.Add(1)
            notifySlow(ev.Client) // 非阻塞投递一行"系统提示: 服务繁忙，正在排队…"
        case <-ctx.Done():
            return ctx.Err()
        }
    }
}
```

`fallback` 的切换条件：`XADD` 连续失败 3 次（约 300ms）即切到直写 MySQL；后台每 5s 探活一次，成功即切回 Stream。切换期间**只走一条路**，不双写——重复统计由 `uk_msg_id` 兜底，但没必要主动制造重复。

| 情境 | 行为 | 用户可见影响 |
|---|---|---|
| 正常 | 异步批量 `XADD` | 无 |
| Redis 变慢 / 消费积压 | 入队阻塞 → 会话读循环暂停 → TCP 接收窗口收缩 → 客户端发送变慢 | 发言延迟上升，**一条不丢** |
| `XADD` 连续失败（Redis 宕） | 切 `fallback.SaveBatch` 直写 MySQL（200 条/批），后台探活，恢复即切回 | 无感 |
| Redis 与 MySQL 同时不可用 | 入队阻塞 + 指数退避，每 30s 回一行"服务繁忙"，继续等待 | 发言卡住、客户端可重发；已入队的不丢 |
| 停机时两者仍不可用 | `Close` 把剩余批量写 `data/spool/*.jsonl`，下次启动重放 | 无感（重启后补齐） |

**没有 `CHAT_QUEUE_MODE` 开关**：一个"可以丢"的开关，迟早会在某次排障中被打开。这里固定为"牺牲延迟、不牺牲数据"。

观测：每 30s 汇总一条日志，记录 `stalled` 次数、最长阻塞时长、`XLEN` 与消费者进度差；后者超过 5 万条即告警，提示扩容或排查消费者。

### 5.5 消费端：至少一次 + PEL 自愈

```go
// internal/mqueue/consumer.go（骨架）
func (c *Consumer) Run(ctx context.Context) error {
    // "0" 而非 "$"：首次建组也能消费到建组之前已入队的消息。
    c.rdb.XGroupCreateMkStream(ctx, c.stream, c.group, "0")
    for ctx.Err() == nil {
        streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
            Group: c.group, Consumer: c.name,
            Streams: []string{c.stream, ">"}, Count: 200, Block: 2 * time.Second,
        }).Result()
        if errors.Is(err, redis.Nil) { c.reclaim(ctx); continue } // 空闲时顺手认领僵尸
        c.handle(ctx, streams[0].Messages) // 成功才 XACK
        if atomic.AddInt64(&c.batches, 1)%30 == 0 { c.reclaim(ctx) }
    }
    return nil
}
```

- **PEL 自愈**：`XAUTOCLAIM stream group consumer min-idle 60s start`，把"消费者崩溃/重启后卡在 PEL 里的消息"重新认领。投递次数**不在消息体里**（Stream 条目不可变），要从 `XPENDING stream group - + 10` 的扩展输出取 `delivery-count`；≥3 次转 `chat:stream:msg:dlq` 并 `XACK` 原消息。
- **为什么不用 `message-id` 做去重**：`XADD` 的 id 在重投后不变，但落库幂等键用业务 `msg_id` 更稳（换 Redis 实例/DLQ 重放都成立）。
- **批量事务**：一批 200 条 = 1 个事务（messages 多行插入 + 计数 upsert）。单批失败整批回滚 → 不 ACK → 重试，依赖 `uk_msg_id` 保证重放安全。

### 5.6 幂等

```sql
INSERT INTO messages (msg_id, sender_id, sender_name, content, kind, created_at)
VALUES (?,?,?,?,?,?),(?,?,?,?,?,?) ...
ON DUPLICATE KEY UPDATE msg_id = msg_id;  -- 重复即空操作
```

计数更新同理，用"每批聚合后的增量 + `ON DUPLICATE KEY UPDATE x = x + VALUES(x)`"，不要逐条累加（一次网络往返搞定）。

### 5.7 优雅停机（否则队列就是个漏勺）

`cmd/server/main.go` 从 `log.Fatal` 改为：

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
// ... 启动各组件，全部接受 ctx
<-ctx.Done()
shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout) // 默认 10s
defer cancel()
srv.Shutdown(shutdownCtx)   // 1. 停 Accept、通知在线会话、等现有会话退出
q.Close(shutdownCtx)        // 2. 排空 → 刷最后一批 XADD；Redis 不可用则直写 MySQL；仍失败则落盘
cons.Stop()                 // 3. 处理完当前批即退（未消费的留在 Stream，下次启动继续）
rank.Flush(shutdownCtx)     // 4. 最后 500ms 的排名增量（可丢，可由 MySQL 重建）
rdb.Close(); db.Close()
```

顺序即依赖：**先断新流量，再排空缓冲，再停消费者，最后关连接**。`tcp.Server` 需要新增 `Shutdown(ctx)`：关闭 listener → 向每个会话写一行"服务端维护中" → 等待 `WaitGroup`（活跃会话）→ 超时则强制 `conn.Close()`。

按 D3，停机**不设"丢弃式超时"**：`ShutdownTimeout` 到点后 `q.Close` 也不放弃剩余数据，而是转入 spool 落盘，下次启动时**先重放 spool、再启动消费者**。

- 落盘路径：`data/spool/<unix>.jsonl`，每行一条消息事件；
- 必须挂卷（compose 的 `chat_spool`），否则容器重建就白写了；
- 重放完成的文件改名 `.done`，保留 7 天供核对；
- 重放同样幂等（`uk_msg_id`），重放途中崩溃只会造成重复，不会造成丢失。

为什么可以"慢 10 秒"：SIGTERM 后编排层还有宽限期（compose 里显式写 `stop_grace_period: 30s`）。聊天室不是延迟敏感的在线交易，多停几秒远好过丢消息。

### 5.8 顺带解决的两件事

- **离线消息**：投递时若 `Presence` 判定不在线，`LPUSH chat:offline:{uid}` + `LTRIM 0 99`（限 100 条），TTL 7 天；下次登录 `LRANGE` 补发后 `DEL`。这才是"聊天室"该有的完整度。
- **多实例广播**（**决策 D1：不做**）：只在 Hub 广播处留一个 `Broadcaster` 接口占位，不实现 Redis Pub/Sub。README 与 compose 注释写明"不要 `docker compose up --scale server=2`"——两个副本的用户会互相看不见，且同一账号的"单点登录"判定也会各算各的。

---

## 六、功能三：用户信息 Redis 缓存

### 6.1 缓存什么、不缓存什么

| 数据 | 是否缓存 | 理由 |
|---|---|---|
| 资料（id/username/nickname/avatar/bio/status/计数） | ✅ HASH `chat:user:{id}` | 排行榜、`/me`、欢迎语高频读 |
| 用户名 → id 映射 | ✅ STRING `chat:user:name:{u}` | 登录/资料页省一次查询 |
| **password_hash** | ❌ 不入缓存 | bcrypt 校验是登录耗时主体（cost 12 ≈ 200ms），缓存 hash 只省掉一次主键查询，却把凭据扩散到第二个存储；**不划算** |
| 在线状态 | ✅ `chat:online` ZSET | 见 6.5 |

**登录路径保持不变（直查 MySQL）**：安全边界清晰，也避免"改密码后缓存里还是旧 hash"的一致性问题。

### 6.2 读写时序（Cache-Aside）

```
读：GetProfile(id)
  ├─ HGETALL chat:user:{id} 命中 → 反序列化返回
  ├─ 未命中 → EXISTS chat:user:miss:{id}
  │            ├─ 命中 → 直接返回 ErrNotFound（不查库）
  │            └─ 未命中 → singleflight 合并并发回源 → SELECT ... FROM users
  │                         ├─ 查无 → SET chat:user:miss:{id} 1 EX 60 → ErrNotFound
  │                         └─ 查有 → HSET chat:user:{id} + EXPIRE 30m+jitter → 返回
写：UpdateProfile（改昵称/头像）
  ├─ UPDATE users SET ...
  ├─ DEL chat:user:{id}（以及 chat:user:name:{username}，若改了名）
  └─ 500ms 后异步再 DEL 一次（延迟双删，覆盖"读旧值→写库→回填旧缓存"的窗口）
```

### 6.3 三大经典问题，逐个给对策

| 问题 | 触发 | 对策 |
|---|---|---|
| 缓存穿透 | 请求不存在的 id（如 `/me` 被构造、排名里残留已删用户） | 空值缓存 60s（`chat:user:miss:{id}`）+ 参数侧 id 有界校验 |
| 缓存击穿 | 热点用户缓存到期瞬间并发回源 | `singleflight.Group` 按 id 合并 + 回源后 `SETNX` 预热 |
| 缓存雪崩 | 同一批用户 TTL 同时到期 | TTL 加 0~5 分钟随机抖动；服务启动**不批量预热**（懒加载），只在登录成功后预热自己那条 |

并发回源骨架：

```go
// internal/user/service.go
func (s *Service) Profile(ctx context.Context, id uint64) (*Profile, error) {
    if p, ok := s.cache.Get(ctx, id); ok { return p, nil }
    v, err, _ := s.sf.Do(strconv.FormatUint(id, 10), func() (any, error) { return s.load(ctx, id) })
    if err != nil { return nil, err }
    return v.(*Profile), nil
}
```

`singleflight` 来自 `golang.org/x/sync`（已在本地模块缓存中）。

### 6.4 一致性边界

- **接受"最多 30 分钟 + 二次删除"的最终一致**，不做 binlog 订阅（规模不够，成本过高）。
- 昵称/头像这类"展示字段"允许短时旧值；`status`（禁言/封禁）**不读缓存判断**——会话层在登录时把状态读进内存并在每次发言前比对内存值，改状态时通过系统广播让在线会话失效，避免"封了还能说话"。
- 提供 `/me` 的 `缓存命中` 标识（仅调试日志），便于验证命中率。

### 6.5 在线状态：顺便把"僵尸连接"一起治了

用**带 score 的 ZSET** 而不是一堆带 TTL 的 key：

```go
func (p *Presence) Touch(ctx, uid)   // ZADD chat:online {now} {uid}
func (p *Presence) Leave(ctx, uid)   // ZREM chat:online {uid}
func (p *Presence) Count(ctx)         // ZREMRANGEBYSCORE -inf now-90 → ZCARD
func (p *Presence) IsOnline(ctx, uid) // ZSCORE 与 now-90 比较
```

好处：**过期数据自愈**，无需定期全量清理；`ZCARD` 就是准实时在线人数。会话层每 30s 心跳一次 `ZADD`，90s 无心跳自然被判离线——把"半开连接占名额"的问题一并解决（配合 `SetKeepAlive` + 读超时）。

### 6.6 附带修复：协议上限对齐

当前客户端缓冲 4096（`cmd/client/client.go:99`）、服务端 1024（`transport/tcp/server.go:87`），客户端以为发出去了、服务端已截断。统一为常量 `MaxLineBytes = 1024`（放 `internal/lineproto`），两端共用；`messages.content` 的 `VARCHAR(1024)` 与之对应（字符数 ≥ 字节数，utf8mb4 下安全）。

---

## 七、功能四：Docker 编排补 Redis

### 7.1 compose 增量（改动集中在 3 处）

```yaml
services:
  redis:
    image: redis:7.4-alpine
    restart: unless-stopped
    # 口令经环境变量注入；appendonly 保证队列消息跨重启不丢。
    command:
      - sh
      - -c
      - exec redis-server --requirepass "$$REDIS_PASSWORD"
        --appendonly yes --appendfsync everysec
        --maxmemory 256mb --maxmemory-policy noeviction
    environment:
      REDIS_PASSWORD: "${REDIS_PASSWORD:-CHANGE_ME_REDIS}"
    volumes:
      - chat_redis_data:/data
    healthcheck:
      test: ["CMD-SHELL", "redis-cli -a \"$$REDIS_PASSWORD\" ping | grep -q PONG"]
      interval: 5s
      timeout: 3s
      retries: 12
      start_period: 10s
    # 刻意不发布 6379：与 mysql 保持一致的"只在内网可达"策略。

  server:
    depends_on:
      mysql:
        condition: service_healthy
      redis:
        condition: service_healthy      # 缺这一条，server 会抢在 redis 就绪前 Ping 失败退出
    # 停机时允许更长的排空时间（决策 D3），失败则落 spool，不丢消息。
    stop_grace_period: 30s
    volumes:
      - chat_spool:/app/data            # 落盘兜底目录，必须持久化，否则容器重建即丢
    environment:
      TZ: Asia/Shanghai                  # 日榜按天切分依赖本地时区
      CHAT_DB_DSN: "chat:${DB_PASSWORD:-CHANGE_ME_PASSWORD}@tcp(mysql:3306)/chatroom?charset=utf8mb4&parseTime=true&loc=Local"
      CHAT_REDIS_ADDR: "redis:6379"
      CHAT_REDIS_PASSWORD: "${REDIS_PASSWORD:-CHANGE_ME_REDIS}"
      CHAT_REDIS_REQUIRED: "true"
      CHAT_QUEUE_SPOOL_DIR: "/app/data/spool"

volumes:
  chat_mysql_data:
  chat_redis_data:      # 少了这一行，容器一重建队列和榜单全空
  chat_spool:           # 停机落盘兜底（5.7）
```

mysql 服务同样补 `TZ: Asia/Shanghai`，保证 `created_at`、`day` 与榜单切天一致。

### 7.2 配置项总表（`internal/config` 一处解析 + 默认值 + 校验）

| 变量 | 默认 | 说明 |
|---|---|---|
| `CHAT_ADDR` | `:8000` | 监听地址（容器内必须 `0.0.0.0`） |
| `CHAT_DB_DSN` | 同现有 `DefaultDSN` | MySQL |
| `CHAT_DB_MAX_OPEN` / `CHAT_DB_MAX_IDLE` | 20 / 10 | 连接池 |
| `CHAT_REDIS_ADDR` | `127.0.0.1:6379` | 逗号分隔支持集群（可选） |
| `CHAT_REDIS_PASSWORD` / `CHAT_REDIS_DB` | 空 / 0 | 认证 |
| `CHAT_REDIS_REQUIRED` | `false`（compose 置 true） | Redis 不可用是否致命 |
| `CHAT_MAX_CLIENTS` | 100 | 现有常量上移为配置 |
| `CHAT_SESSION_IDLE` | 90s | 读超时/心跳窗口 |
| `CHAT_RANK_FLUSH` | 500ms | 排名缓冲刷写间隔 |
| `CHAT_RANK_DAY_TTL` | 192h | 日榜保留 8 天 |
| `CHAT_QUEUE_BATCH` | 200 | 单批 XADD / 落库条数 |
| `CHAT_QUEUE_MAXLEN` | 200000 | Stream 背压阈值：`XLEN` 达到即阻塞生产者（**不裁剪**） |
| `CHAT_QUEUE_SPOOL_DIR` | `data/spool` | 停机落盘目录（compose 挂卷） |
| `CHAT_CACHE_TTL` | 30m | 资料缓存 |
| `CHAT_SHUTDOWN_TIMEOUT` | 10s | 优雅停机上限（D3 后放宽） |

校验规则：`CHAT_REDIS_REQUIRED=true` 时 `CHAT_REDIS_ADDR` 不能为空；`DSN` 必须含 `parseTime=true`（否则 `DATETIME` 扫不出来）；`MaxClients > 0`。配置错误直接 `log.Fatalf` 并打印具体变量名。

### 7.3 探活与启动顺序

- `store/redis.Open`：`Ping` 退避 10 次 × 2s（与 MySQL 现有策略一致，`mysql.go:52-62`），失败时按 `REQUIRED` 决定返回错误还是降级。
- 连接参数：`DialTimeout 2s`、`ReadTimeout 500ms`、`WriteTimeout 500ms`、`PoolSize 20`、`MaxRetries 2`——**读超时必须远小于会话间隔**，否则 Redis 抖动会拖住聊天。
- Redis 就绪后执行一次自检：`XGROUP CREATE`（`MKSTREAM` 幂等）、`ZCARD` 检查是否需重建总榜。

### 7.4 持久化、内存与安全

| 项 | 选择 | 说明 |
|---|---|---|
| 持久化 | AOF `everysec` | 队列消息最多丢 1 秒；RDB 只作冷备 |
| 内存上限 | 256MB | 单机聊天室够用；超限写入会报 `OOM command not allowed` |
| 淘汰策略 | `noeviction` | **不能用 `allkeys-lru`**：它会安静地淘汰 PEL 和排行榜。宁可写入报错，由应用降级 |
| 端口 | 不发布 | 只在 compose 网络内可达 |
| 口令 | `requirepass` + `.env` | `docker inspect` 可见（与 MySQL 同等），内网隔离下可接受；后续可升 ACL 用户 |
| 数据卷 | `chat_redis_data` | `docker compose down -v` 才清空，**写进 README 警告** |

`noeviction` 的应用侧义务：所有写命令都要处理 `OOM command not allowed`（错误码 `OOM`），捕获后按降级矩阵处理，不能 panic 也不能静默。

### 7.5 运维命令（写进 README）

```bash
docker compose -f deploy/compose.yaml ps
docker compose -f deploy/compose.yaml exec redis redis-cli -a "$REDIS_PASSWORD" INFO memory
docker compose -f deploy/compose.yaml exec redis redis-cli -a "$REDIS_PASSWORD" XLEN chat:stream:msg
docker compose -f deploy/compose.yaml exec redis redis-cli -a "$REDIS_PASSWORD" XPENDING chat:stream:msg chat-persist
# 重放死信（人工介入）
docker compose -f deploy/compose.yaml exec redis redis-cli -a "$REDIS_PASSWORD" XRANGE chat:stream:msg:dlq - + COUNT 10
```

---

## 八、代码改造清单

### 8.1 新增文件

| 文件 | 职责 | 预估 |
|---|---|---|
| `internal/config/config.go` | 环境变量解析、默认值、校验 | 120 行 |
| `internal/store/redis/client.go` | 连接池、Ping 退避、降级开关 | 90 行 |
| `internal/store/redis/keys.go` | 全部 key 的唯一构造点 | 70 行 |
| `internal/store/mysql/migrate.go` | 版本表 + 校验和 + 顺序执行 | 110 行 |
| `internal/store/mysql/user.go` | 资料读、计数累加、登录时间、昵称更新 | 150 行 |
| `internal/store/mysql/message.go` | 批量幂等插入、历史分页 | 110 行 |
| `internal/store/mysql/activity.go` | 日聚合 upsert、总榜重建查询 | 90 行 |
| `internal/store/mysql/session.go` | 会话开/关、启动时收敛未闭合会话 | 90 行 |
| `internal/user/service.go` | 资料服务（cache-aside + singleflight） | 160 行 |
| `internal/user/cache.go` | 序列化、空值缓存、TTL 抖动 | 100 行 |
| `internal/user/presence.go` | 在线 ZSET：心跳、过期自愈、在线人数 | 110 行 |
| `internal/activity/ranker.go` | 缓冲 + pipeline 刷写 + 查询 | 200 行 |
| `internal/activity/board.go` | 日/周/总榜 key 与合并 | 110 行 |
| `internal/activity/score.go` | 计分纯函数（权重、上限） | 60 行 |
| `internal/mqueue/message.go` | 事件结构、msg_id | 60 行 |
| `internal/mqueue/producer.go` | 阻塞入队（背压）、批量 XADD、失败直写 | 220 行 |
| `internal/mqueue/spool.go` | 停机落盘与启动重放 | 90 行 |
| `internal/mqueue/consumer.go` | 消费组、PEL 认领、批量落库、DLQ | 240 行 |
| `internal/chat/command.go` | 文本 → 命令，纯函数 | 90 行 |
| `internal/chat/render.go` | 榜单/资料多行视图 | 100 行 |
| `internal/transport/tcp/commands.go` | 命令分发（/top /rank /me /nick /help） | 220 行 |
| `internal/transport/tcp/session.go` | 心跳、在线状态、时长结算 | 140 行 |
| `internal/idgen/ulid.go` | 26 位 ULID（标准库实现） | 60 行 |
| `migrations/002..005_*.sql` | 四张表/字段扩展 | 90 行 |
| `docs/protocol.md`、`README.md`、`Makefile`、`deploy/.env.example` | 工程化配套 | — |

合计约 **2 800 行**（含注释），是当前代码量的 2.8 倍——所以必须分阶段，不能一次合入。

### 8.2 修改文件

| 文件 | 改动 | 风险 |
|---|---|---|
| `cmd/server/main.go` | 全部重写为装配 + 优雅停机 | 低（无业务逻辑） |
| `internal/chat/hub.go` | `RegisterName/UnregisterName` → `Join(Member)/Leave`；`Message` 加 `ID/UserID/Kind/At`；新增 `KindRaw` 分支避免榜单多行被 `%50s` 排版破坏 | **中**：改的是并发核心，必须同步改 `hub_test.go` 并 `-race` |
| `internal/transport/tcp/server.go` | 抽 `Shutdown`；读循环接命令解析；接心跳/限流；`MaxClients` 从常量变配置 | 中 |
| `internal/account/account.go` | `INSERT` 补 `nickname`；`Login` 成功后 `TouchLogin`；依赖从 `*sql.DB` 改为 `*mysql.Store` | 低 |
| `internal/store/mysql/mysql.go` | 改为 `Open(ctx, dsn, pool) (*Store, error)`，内部调 `Migrate` | 低 |
| `cmd/client/client.go` | 连接成功打印 `/help` 提示；本地 `/quit` 保留；缓冲常量改共用 | 低 |
| `internal/lineproto/reader.go` | 导出 `MaxLineBytes` 常量 | 低 |
| `deploy/compose.yaml`、`deploy/.env` | 加 redis + 卷 + 依赖 + TZ | 低 |
| `go.mod` / `go.sum` | `+github.com/redis/go-redis/v9`、`+golang.org/x/sync`；测试用 `github.com/alicebob/miniredis/v2` | 低 |

### 8.3 Hub 改造细节（唯一有并发风险的一处）

现状：`names map[string]bool` 以**登录名**为键（`chat/hub.go:39,58-75`）。加了昵称之后，改昵称的会话会被当成"新用户"，而"同一账号只能在线一处"的语义也会失真。改成以 **userID** 为键：

```go
type Member struct {
    ID   uint64   // users.id，唯一身份
    Name string   // 展示名：nickname，空则 username
    Out  Client
}

// Join 原子地占坑：同一 ID 已在线返回 false（对应"该账号已在其他终端登录"）。
func (h *Hub) Join(m Member) bool

// Message 增加身份与路由字段
type Kind int
const (
    KindChat Kind = iota // 保留现有右对齐渲染
    KindSystem            // "[系统]" 前缀
    KindRaw               // 原样输出：多行榜单、/me 等，不做 50 列对齐
)

type Message struct {
    ID     string
    Kind   Kind
    Owner  Client
    UserID uint64
    Name   string
    Content string
    At     time.Time
}
```

`hub_test.go` 相应改为 `Join`/`Leave`，并补一条"同一 ID 二次 Join 被拒"的用例。

---

## 九、分阶段实施计划

原则：**每个阶段结束时 `go build ./... && go vet ./... && go test -race ./...` 通过，且 `docker compose up` 能跑真实对话。** 阶段 0 是前置，阶段 2~4 三步可以并行开发但按顺序合并。

### 阶段 0 · 地基（约 1.5 天）

1. `internal/config`：所有环境变量收敛，`main.go` 只调 `config.Load()`。
2. `internal/store/mysql/migrate.go` + 把 001 纳入版本表。
3. 优雅停机：`signal.NotifyContext` + `tcp.Server.Shutdown` + `db.Close`。
4. `README.md`（环境变量表 + 三条命令）、`Makefile`（build/test/vet/up/logs）、`docs/protocol.md`（现有行协议 + `/quit` 语义）。

验收：`go test -race ./...` 绿；`Ctrl+C` 后服务端 1s 内退出且无连接泄漏日志；`docker compose -f deploy/compose.yaml up -d` 仍可对话。

Commit：`chore(config): 环境变量收敛与优雅停机；feat(store): 版本化迁移器`

### 阶段 1 · Schema 扩展 + Redis 接入（约 1.5 天）

1. 迁移 `002`~`005`，`Migrate` 执行；`users` 回填昵称。
2. `store/redis`：连接、探活、`keys.go`。
3. compose 增加 redis（含卷、healthcheck、TZ、depends_on），`.env` 加 `REDIS_PASSWORD`。
4. `CHAT_REDIS_REQUIRED` 的降级分支（此时只用于启动自检）。

验收：`docker compose up` 后 `server` 日志出现 `Redis 连接就绪`；`docker compose exec mysql mysql -e "SHOW TABLES"` 看到 4 张新表 + `schema_migrations`；停掉 redis 再起 server，`REQUIRED=true` 时明确报错退出。

Commit：`feat(store): users 资料扩展 + 消息/活跃度/会话表 + Redis 接入`

### 阶段 2 · 用户资料缓存（约 1.5 天）

1. `user.Service`（cache-aside + singleflight + 空值缓存 + TTL 抖动）。
2. `account` 改为依赖 `*mysql.Store`；登录成功写 `last_login_at`、预热缓存。
3. Hub 改用 `Member`（userID 键），展示名取 `nickname || username`。
4. `/me` 命令 + 改昵称的 `UpdateProfile`（含延迟双删）。

验收：`/me` 第二次调用日志显示 `cache=hit`；并发 50 个请求同一 id，MySQL 只出现 1 次 `SELECT`（slow log 或注入计数断言）；改昵称后 1 秒内 `/top` 展示新名。

Commit：`feat(user): 资料缓存（cache-aside/singleflight/空值缓存）`

### 阶段 3 · 活跃度排名（约 2 天）

1. `activity` 计分 + 缓冲刷写 + 榜单查询 + 重建。
2. `chat/command.go` 解析 + `transport/tcp/commands.go` 分发（`/help /top /rank /me /nick`）。
3. 限流与去重（防刷）。
4. 会话心跳 → 在线时长累加。

验收：两个客户端互发消息，`/top` 分数按"3 分/条 + 在线分钟"增长；`/rank` 名次正确；同一内容连发 5 次只加 3 分；`FLUSHDB` 后重启 server，总榜从 MySQL 重建。

Commit：`feat(activity): Redis 活跃度日榜/总榜 + 命令层`

### 阶段 4 · 异步消息队列（约 2 天）

1. `idgen` + `mqueue` 生产/消费 + 幂等落库 + DLQ + PEL 认领。
2. 生产端背压：阻塞入队、`XLEN` 阈值、失败直写 MySQL——**不实现任何丢弃分支**。
3. 停机链路：`q.Close` 排空 → spool 落盘 → 启动先重放 spool 再消费。
4. 离线消息投递；消费端累加 `user_activity_daily` 与 `users` 计数。

验收：100 并发发 1 万条，`COUNT(*) = COUNT(DISTINCT msg_id) = 10000`；消费中 `kill -9` 消费者再启动，PEL 被认领、总数不多不少；**停掉 redis 60s 期间继续发言，消息全部经直写落库，恢复后无重复**；**SIGTERM 且 redis 同时不可用，剩余消息进 spool，重启重放补齐**；停机日志出现 `drain done`。

Commit：`feat(mqueue): Redis Stream 异步队列 + 背压 + 幂等落库 + 死信`

### 阶段 5 · 联调、压测与收尾（约 1 天）

1. `deploy/.env.example`、README 补齐运维章节与"`down -v` 会清库"警告。
2. `cmd/loadtest`（可选）：n 个并发客户端，统计吞吐、丢消息数、排名正确性。
3. 全套验收清单跑一遍，写 `docs/验收记录.md`。

---

## 十、测试策略

| 层级 | 范围 | 工具 | 关键断言 |
|---|---|---|---|
| 纯单测 | `chat.Parse`、`activity.Score`、`idgen` | `go test` | 命令边界（`//`、空参数、超长名）、权重与上限 |
| 假 Redis 单测 | `activity`、`user`、`mqueue`（除 `XAUTOCLAIM`/Stream 高级命令） | `alicebob/miniredis/v2` | 刷写批次正确、TTL 抖动、命中/穿透/并发回源只查一次库 |
| 并发 | `chat` | `go test -race` | Join/Leave/Broadcast 无死锁、同 ID 只在线一次 |
| 集成 | 全链路 | `docker compose` + 真实 Redis/MySQL | 见阶段验收 |
| 故障注入 | `mqueue`、`ranker` | 停 Redis 60s / 停 MySQL 30s / SIGTERM | 发送数 = 落库数 + spool 数，且无重复、无丢失 |
| 压测 | 100 并发 / 1 万条 | 自写客户端 | p99 广播延迟、消息零丢失、排名可重建 |

**不依赖 Docker 跑单测**是硬要求：`go test ./...` 在只有 Go 的机器上必须全绿，miniredis 承担这个职责（Streams 在 miniredis v2 已支持；`XAUTOCLAIM` 若版本不支持，则该用例放进 `//go:build integration` 的集成测试）。

---

## 十一、风险与取舍

| # | 风险 | 触发条件 | 影响 | 对策 |
|---|---|---|---|---|
| 1 | Redis 成为新的单点 | Redis 宕机 | 排名/缓存不可用；队列降级直写 | `REQUIRED` 开关 + 降级矩阵；compose `restart: unless-stopped` + AOF |
| 2 | 消息积压导致变慢（D3 的代价） | Redis 变慢 / 消费停滞 | 发言延迟上升、内存上涨 | 入队阻塞背压 + `XLEN` 阈值 + 直写兜底；只变慢，不丢 |
| 3 | 重复落库 | 消费重试 / PEL 重投 | 统计虚高 | `uk_msg_id` + `ON DUPLICATE KEY UPDATE`；计数按批聚合 |
| 4 | Stream 增长 | 消费停滞 | 内存打满、写入被拒 | 生产端按 `XLEN` 阈值阻塞（不裁剪）+ `XPENDING` 监控 + DLQ |
| 5 | 内存 OOM | 数据量超 256MB | 写入报 `OOM` | `noeviction` + 捕获错误降级 + 监控 `used_memory` |
| 6 | 刷分 | 高频发言/重复内容 | 榜单失真 | 每分钟 20 条上限 + 相同内容去重 + 日上限 600 + 禁言 |
| 7 | 缓存不一致 | 并发写 + 回填 | 展示旧昵称 ≤ 30 分钟 | 延迟双删 + 短 TTL；`status` 不走缓存 |
| 8 | 单副本限制（D1） | 起第二个 server | 广播不互通 | README/compose 注明不要 scale；`Broadcaster` 仅留接口 |
| 9 | 迁移改错 | 历史迁移被改 | 校验和不一致启动失败 | 只允许新增迁移文件，禁止修改已发布文件（CI 可加校验） |
| 10 | 复杂度上升 | 5 个新包 + 3 个依赖 | 维护成本 | 每阶段独立可交付；接口由消费方定义，单测不碰 IO |
| 11 | spool 堆积 | Redis 与 MySQL 长时间同时不可用 | 磁盘占满 | 启动重放即清理、7 天后归档、目录大小告警 |

**明确不做的**：ORM、多房间、端到端加密、Redis 集群、binlog 订阅、Kafka。

---

## 十二、验收清单

- [ ] `go build ./...`、`go vet ./...`、`go test -race ./...` 全绿（无 Docker）
- [ ] `docker compose -f deploy/compose.yaml config` 不报错；`up -d` 后 `ps` 三个服务均 `healthy`
- [ ] `redis-cli ping` 在 compose 网络内返回 `PONG`；宿主 `6379` 不可直连
- [ ] `SHOW TABLES` 含 `users`、`messages`、`user_activity_daily`、`user_sessions`、`schema_migrations`
- [ ] `DESC users` 含 nickname/avatar_url/bio/status/total_messages/total_online_seconds/last_login_at/last_seen_at
- [ ] `/help`、`/top`、`/rank`、`/me`、`/nick` 输出符合 `docs/protocol.md`
- [ ] 两条客户端发言后 `/top` 分数递增；同日重登不重复加登录分
- [ ] 相同内容 60s 内连发只计一次；每分钟第 21 条起只广播不加分
- [ ] `docker compose restart redis` 后：聊天变慢但不中断，恢复后排名不丢（AOF），`XLEN` 有界
- [ ] 停 redis 60s 期间发言：消息全部经直写落库，无一条丢失；恢复后自动切回 Stream 且无重复
- [ ] SIGTERM 且 redis 同时不可用：剩余消息落入 `data/spool`，重启重放后总数对得上
- [ ] 消费端重启后 `XPENDING` 归零，`messages` 无重复（`COUNT(*) = COUNT(DISTINCT msg_id)`）
- [ ] 改昵称后 ≤1s 内 `/top` 显示新名（缓存已失效）
- [ ] `SIGTERM` 后 30s 内（`stop_grace_period`）进程退出，日志显示 `drain done / spooled N`
- [ ] `go list -deps ./internal/chat` 不含任何本项目包
- [ ] README 三条命令（填 `.env` → `make up` → `make client`）能让新人跑起来

---

## 附录 A · 关键骨架

### A.1 装配与停机（`cmd/server/main.go`）

```go
func main() {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    cfg, err := config.Load()
    if err != nil { log.Fatalf("配置错误: %v", err) }

    db, err := mysql.Open(ctx, cfg.DB)          // 内含 Migrate
    if err != nil { log.Fatalf("数据库不可用: %v", err) }
    defer db.Close()

    rdb, err := redisstore.Open(ctx, cfg.Redis) // REQUIRED=false 时返回 noop 客户端
    if err != nil { log.Fatalf("Redis 不可用: %v", err) }
    defer rdb.Close()

    users := user.NewService(db, rdb, cfg.Cache)
    rank := activity.NewRanker(rdb, cfg.Rank)
    q := mqueue.NewProducer(rdb, db, cfg.Queue)
    cons := mqueue.NewConsumer(rdb, db, cfg.Queue)

    go rank.Run(ctx)
    go q.Run(ctx)
    go cons.Run(ctx)

    hub := chat.NewHub()
    go hub.Run()

    srv := &tcp.Server{Addr: cfg.Addr, Hub: hub, Account: account.New(db), Users: users,
        Rank: rank, Presence: user.NewPresence(rdb), Queue: q, Max: cfg.MaxClients}

    go func() {
        if err := srv.ListenAndServe(); err != nil && !errors.Is(err, net.ErrClosed) {
            log.Printf("监听退出: %v", err)
            stop()
        }
    }()

    <-ctx.Done()
    sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
    defer cancel()
    srv.Shutdown(sctx)    // 停 Accept → 通知会话 → 等退出
    q.Close(sctx)         // 排空 → 刷最后一批；Redis 不可用则直写，仍失败则 spool
    cons.Stop()           // 当前批处理完即退
    rank.Flush(sctx)      // 最后 500ms 的排名增量
}
```

### A.2 命令解析（`internal/chat/command.go`，纯函数）

```go
type Command struct{ Name string; Args []string }

// Parse 返回 (cmd, true) 表示命令；(msg, false) 表示普通聊天内容。
// 转义：以 "//" 开头视为普通消息（会话层去掉一个 '/' 后广播），避免把路径类文本当命令。
func Parse(line string) (Command, bool) {
    if !strings.HasPrefix(line, "/") { return Command{}, false }
    if strings.HasPrefix(line, "//") { return Command{}, false }
    fields := strings.Fields(strings.TrimPrefix(line, "/"))
    if len(fields) == 0 { return Command{}, false }
    name := strings.ToLower(fields[0])
    switch name {
    case "help", "top", "rank", "me", "nick", "quit":
        return Command{Name: name, Args: fields[1:]}, true
    default:
        return Command{Name: "unknown", Args: fields}, true
    }
}
```

### A.3 ULID（`internal/idgen/ulid.go`，标准库）

```go
// New 返回 26 位 Crockford Base32：前 10 位编码毫秒时间戳，后 16 位编码 80 位随机数。
// 时间有序，可按 id 排序；同一毫秒内靠随机位区分（碰撞概率可忽略）。
func New() string
```

不引第三方 ULID 库的理由：只需要"时间有序 + 唯一"，50 行标准库足够，少一个传递依赖。

### A.4 缓存读写（`internal/user/cache.go`）

```go
type cacheEntry struct {
    ID uint64; Username, Nickname, Avatar, Bio string
    Status uint8; TotalMessages, TotalOnline uint64
    CreatedAt time.Time
}

func (c *Cache) Get(ctx context.Context, id uint64) (*Profile, bool)
func (c *Cache) Set(ctx context.Context, p *Profile) error      // TTL + 0~5m 抖动
func (c *Cache) SetMissing(ctx context.Context, id uint64) error // 60s 空值
func (c *Cache) Del(ctx context.Context, id uint64) error
```

Hash 字段用短名控制体积（`id,u,n,a,b,s,tm,to,ct`），一个用户约 150 字节，1 万用户 ≈ 1.5MB，与 `maxmemory 256mb` 相比可忽略。

---

## 附录 B · 协议扩展（`docs/protocol.md` 的内容框架）

```
传输：TCP，一行一条（\n 结尾），UTF-8，单行上限 1024 字节，超长截断并追加系统提示。

客户端 → 服务端
  <任意文本>          聊天内容（不得以 '/' 开头，或写成 '//' 转义）
  /help               命令列表
  /top [n]            今日榜前 n 名（默认 5，上限 20）
  /rank               我的今日榜与总榜名次
  /me                 我的资料（昵称/累计消息/累计在线）
  /nick <名字>        修改昵称（1-16 字符，禁止空白与控制字符）
  /quit               主动退出（客户端本地也会拦截）

服务端 → 客户端（纯文本行，保持向后兼容，不引入 JSON 帧）
  系统提示: ...                      错误/公告
  <昵称>: <内容>                     他人消息
  <50 列右对齐> <内容> :[我]         本人消息（现有渲染保持不变）
  [系统] ...                         系统事件（进入/离开/服务端维护）
  =========== 榜单 ===========        多行块，KindRaw 原样下发，不做对齐
```

客户端兼容性：现有客户端只做 `io.Copy` 打印，服务端新增的输出**全部是文本行**，老客户端不改也能显示；要享受 `/top` 只需手输命令。

---

## 附录 C · 依赖与工具链

```bash
# 新增依赖（需联网；请在本机普通终端执行，勿在受限沙箱里跑）
go get github.com/redis/go-redis/v9     # v9 系列，当前 v9.23.x
go get golang.org/x/sync                # singleflight（本地模块缓存已有 v0.21.0）
go get -t github.com/alicebob/miniredis/v2   # 仅测试

# 常用
go build ./... && go vet ./... && go test -race ./...
docker compose -f deploy/compose.yaml up -d --build
docker compose -f deploy/compose.yaml logs -f server
```

> 版本锁定：`go.mod` 提交时务必带上 `go.sum`；`GOPROXY=https://goproxy.cn,direct` 已在本机生效，国内网络可用。

---

## 附录 D · 决策落定后的变更点（相对初版）

| 位置 | 初版 | 现版（依 D1/D2/D3） |
|---|---|---|
| 决策记录 | 无 | 新增，三条约束优先于正文任何描述 |
| 4.1 计分 | 权重可调 | 权重冻结为常量，并与 `user_activity_daily` 生成列绑定；改权重 = 改常量 + 新迁移 + 重算历史 |
| 4.3 排名缓冲 | 溢出丢弃并计数 | 去掉丢弃：缓冲键是 userID、天然有界；刷写失败退避重试 |
| 5.2 链路 | 先广播后入队 | 先入队后广播；入队阻塞即背压传导 |
| 5.3 消息体 | `XADD ... MAXLEN ~ 200000` | 去掉 `MAXLEN`；长度由 `XLEN` 阈值背压控制，不裁剪 |
| 5.4 生产端 | `Enqueue` 返回 bool、满则丢弃、`CHAT_QUEUE_MODE` 默认 degraded | 阻塞入队、Redis 失败直写、停机落盘；删除"可丢弃"开关 |
| 5.7 停机 | 5s 超时后放弃剩余数据 | 10s + spool 落盘重放；compose `stop_grace_period: 30s` |
| 6 缓存 | 不涉及 | 无变化（缓存的降级仍是 no-op，不影响消息链路） |
| 7.1 compose | 两个卷 | 三个卷（新增 `chat_spool`） |
| 11 风险 | "消息丢失窗口" | 改为"消息积压导致变慢"，并新增"spool 堆积" |

落定日期：2026-11-10。若后续要推翻其中任何一条，请先改本节与决策记录，再改正文——避免文档里同时存在两套语义。
