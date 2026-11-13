// Package config 汇聚全部环境变量的解析、默认值与校验，是配置的唯一入口。
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// 单行注释：本地裸跑时的数据库连接串兜底，与 deploy 中使用的参数保持一致。
const defaultDSN = "chat:CHANGE_ME_PASSWORD@tcp(127.0.0.1:3306)/chatroom?charset=utf8mb4&parseTime=true&loc=Local"

/**
 * @description 数据库连接参数。
 * @property {string} DSN - MySQL 连接串，必须带 parseTime=true
 * @property {int} MaxOpen - 最大打开连接数
 * @property {int} MaxIdle - 最大空闲连接数
 */
type DB struct {
	DSN     string
	MaxOpen int
	MaxIdle int
}

/**
 * @description Redis 连接参数。
 * @property {string} Addr - 形如 host:port
 * @property {string} Password - requirepass 口令
 * @property {int} DB - 逻辑库编号，本方案固定单库
 * @property {bool} Required - true 时连不上即启动失败；false 时进入降级模式
 */
type Redis struct {
	Addr     string
	Password string
	DB       int
	Required bool
}

/**
 * @description 排名器参数。
 * @property {time.Duration} Flush - 内存缓冲刷写间隔
 * @property {time.Duration} DayTTL - 日榜保留时长
 */
type Rank struct {
	Flush  time.Duration
	DayTTL time.Duration
}

/**
 * @description 消息队列参数。
 * @property {int} Batch - 单批 XADD / 落库条数
 * @property {int64} MaxLen - Stream 背压阈值（只阻塞，不裁剪）
 * @property {string} SpoolDir - 停机落盘目录
 * @property {string} Group - 消费组名
 * @property {string} Consumer - 消费者名
 */
type Queue struct {
	Batch    int
	MaxLen   int64
	SpoolDir string
	Group    string
	Consumer string
}

/**
 * @description 进程级配置快照。
 */
type Config struct {
	Addr            string
	DB              DB
	Redis           Redis
	MaxClients      int
	SessionIdle     time.Duration
	Rank            Rank
	Queue           Queue
	CacheTTL        time.Duration
	ShutdownTimeout time.Duration
}

/**
 * @description 读取并校验全部环境变量。
 * @return {*Config} 配置快照
 * @return {error} 变量非法时返回带变量名的错误，由装配层直接终止启动
 */
func Load() (*Config, error) {
	cfg := &Config{
		Addr: envString("CHAT_ADDR", ":8000"),
		DB: DB{
			DSN:     envString("CHAT_DB_DSN", defaultDSN),
			MaxOpen: envInt("CHAT_DB_MAX_OPEN", 20),
			MaxIdle: envInt("CHAT_DB_MAX_IDLE", 10),
		},
		Redis: Redis{
			Addr:     envString("CHAT_REDIS_ADDR", "127.0.0.1:6379"),
			Password: envString("CHAT_REDIS_PASSWORD", ""),
			DB:       envInt("CHAT_REDIS_DB", 0),
			Required: envBool("CHAT_REDIS_REQUIRED", false),
		},
		MaxClients:  envInt("CHAT_MAX_CLIENTS", 100),
		SessionIdle: envDuration("CHAT_SESSION_IDLE", 90*time.Second),
		Rank: Rank{
			Flush:  envDuration("CHAT_RANK_FLUSH", 500*time.Millisecond),
			DayTTL: envDuration("CHAT_RANK_DAY_TTL", 192*time.Hour),
		},
		Queue: Queue{
			Batch:    envInt("CHAT_QUEUE_BATCH", 200),
			MaxLen:   envInt64("CHAT_QUEUE_MAXLEN", 200000),
			SpoolDir: envString("CHAT_QUEUE_SPOOL_DIR", "data/spool"),
			Group:    "chat-persist",
			Consumer: defaultConsumerName(),
		},
		CacheTTL:        envDuration("CHAT_CACHE_TTL", 30*time.Minute),
		ShutdownTimeout: envDuration("CHAT_SHUTDOWN_TIMEOUT", 10*time.Second),
	}

	if cfg.Redis.Required && strings.TrimSpace(cfg.Redis.Addr) == "" {
		return nil, fmt.Errorf("CHAT_REDIS_REQUIRED=true 时 CHAT_REDIS_ADDR 不能为空")
	}
	// 单行注释：DATETIME 列依赖 parseTime=true 才能扫描进 time.Time，缺失会导致运行时才发现扫库失败。
	if !strings.Contains(cfg.DB.DSN, "parseTime=true") {
		return nil, fmt.Errorf("CHAT_DB_DSN 必须包含 parseTime=true")
	}
	if cfg.MaxClients <= 0 {
		return nil, fmt.Errorf("CHAT_MAX_CLIENTS 必须大于 0，当前为 %d", cfg.MaxClients)
	}
	if cfg.Queue.Batch <= 0 {
		return nil, fmt.Errorf("CHAT_QUEUE_BATCH 必须大于 0，当前为 %d", cfg.Queue.Batch)
	}
	return cfg, nil
}

func envString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func envInt64(key string, fallback int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func envBool(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func envDuration(key string, fallback time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func defaultConsumerName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "server"
	}
	return fmt.Sprintf("consumer-%s-%d", host, os.Getpid())
}
