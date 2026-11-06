package main

import (
	"database/sql"
	"log"
	"os"
	"time"

	// 单行注释：以空白标识符导入，仅借助其 init() 函数向 database/sql 注册 "mysql" 驱动。
	_ "github.com/go-sql-driver/mysql"
)

/**
 * @description 数据库连接参数默认值（占位符）。
 * @details
 * 原因：本地裸跑（不经 docker compose）时没有环境变量注入，需要一份可用的兜底配置。
 * 实现：优先读取环境变量 CHAT_DB_DSN；未设置时回退到本常量。真实部署时请替换其中的占位符口令。
 */
const defaultDSN = "chat:CHANGE_ME_PASSWORD@tcp(127.0.0.1:3306)/chatroom?charset=utf8mb4&parseTime=true&loc=Local"

/**
 * @description 建表语句兜底。
 * @details
 * 原因：容器的 /docker-entrypoint-initdb.d 只在数据卷首次初始化时执行一次，本地裸跑则完全不会执行。
 * 实现：服务端每次启动都执行一次 CREATE TABLE IF NOT EXISTS，幂等且无副作用。
 * 约束：uk_username 唯一索引是并发注册的最终防线，禁止用“先查后插”替代。
 * 约束：utf8mb4_bin 让用户名大小写敏感，避免 Alice 与 alice 互相顶替。
 */
const createUsersTable = `CREATE TABLE IF NOT EXISTS users (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  username      VARCHAR(32)     NOT NULL,
  password_hash VARCHAR(72)     NOT NULL,
  created_at    TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at    TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_username (username)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`

/**
 * @description 全局连接池句柄。
 * @details database/sql 内部自带连接复用与并发保护，多个 handleConn 协程可安全共享同一句柄。
 */
var db *sql.DB

/**
 * @description 初始化数据库连接池并保证 users 表就绪。
 * @details
 * 原因：聊天室服务端启动即需要可用的账号存储，若数据库不可用则后续所有注册登录都会失败。
 * 实现：sql.Open 只做参数校验不建立真实连接，因此必须显式 Ping 探活；容器编排下 MySQL 8 首次启动
 *       要跑初始化，短时间拒绝连接属于正常现象，故做有限次退避重试而非立刻退出。
 * 约束：探活最终失败时直接 log.Fatalf 终止进程，不做“退回纯内存”的降级——静默的数据丢失比启动失败更危险。
 */
func initDB() {
	dsn := os.Getenv("CHAT_DB_DSN")
	if dsn == "" {
		dsn = defaultDSN
	}

	handle, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Fatalf("数据库连接串无效: %v", err)
	}

	// 单行注释：按聊天室并发上限（MaxClients = 100）配置连接池，并设置生命周期以规避 MySQL 空闲超时断连。
	handle.SetMaxOpenConns(20)
	handle.SetMaxIdleConns(10)
	handle.SetConnMaxLifetime(5 * time.Minute)

	var pingErr error
	for i := 1; i <= 10; i++ {
		if pingErr = handle.Ping(); pingErr == nil {
			break
		}
		log.Printf("等待数据库就绪 (%d/10): %v", i, pingErr)
		time.Sleep(2 * time.Second)
	}
	if pingErr != nil {
		log.Fatalf("数据库不可用，启动中止: %v", pingErr)
	}

	if _, err := handle.Exec(createUsersTable); err != nil {
		log.Fatalf("初始化 users 表失败: %v", err)
	}

	db = handle
	log.Println("MySQL 连接就绪，users 表已就绪")
}
