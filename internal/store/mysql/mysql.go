// Package mysql 提供 MySQL 连接池初始化与内嵌迁移执行。
package mysql

import (
	"database/sql"
	_ "embed"
	"log"
	"time"

	// 单行注释：以空白标识符导入，仅借助其 init() 函数向 database/sql 注册 "mysql" 驱动。
	_ "github.com/go-sql-driver/mysql"
)

/**
 * @description 数据库连接参数默认值（占位符）。
 * @details
 * 原因：本地裸跑（不经 docker compose）时没有环境变量注入，需要一份可用的兜底配置。
 * 实现：装配层优先读取环境变量 CHAT_DB_DSN；未设置时回退到本常量。真实部署时请替换其中的占位符口令。
 */
const DefaultDSN = "chat:CHANGE_ME_PASSWORD@tcp(127.0.0.1:3306)/chatroom?charset=utf8mb4&parseTime=true&loc=Local"

/**
 * @description 建表迁移语句，编译期内嵌进二进制。
 * @details
 * 原因：表结构历史上存在 init.sql 与代码常量两个事实来源，迟早漂移；go:embed 让 SQL 以文件形态单点维护，又随二进制分发无外部依赖。
 * 约束：uk_username 唯一索引是并发注册的最终防线，禁止用“先查后插”替代；utf8mb4_bin 保证用户名大小写敏感。
 */
//go:embed migrations/001_users.sql
var createUsersTable string

/**
 * @description 建立连接池、退避探活并执行内嵌迁移。
 * @param {string} dsn - MySQL 连接串
 * @return {*sql.DB} 就绪的连接池句柄（database/sql 内部自带并发保护，可多协程共享）
 * @return {error} 探活或迁移最终失败时返回错误，交由装配层决定中止
 * @details
 * 实现：sql.Open 只做参数校验不建立真实连接，因此必须显式 Ping 探活；容器编排下 MySQL 8 首次启动
 *       要跑初始化，短时间拒绝连接属于正常现象，故做有限次退避重试而非立刻退出。
 * 约束：探活最终失败时向上返回错误而非“退回纯内存”降级——静默的数据丢失比启动失败更危险。
 */
func Open(dsn string) (*sql.DB, error) {
	handle, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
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
		return nil, pingErr
	}

	if _, err := handle.Exec(createUsersTable); err != nil {
		return nil, err
	}

	log.Println("MySQL 连接就绪，users 表已就绪")
	return handle, nil
}
