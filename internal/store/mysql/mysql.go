// Package mysql 提供 MySQL 连接池初始化与版本化迁移执行。
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"time"

	// 单行注释：具名导入以断言驱动返回的 *MySQLError，识别唯一键冲突（错误码 1062）。
	driver "github.com/go-sql-driver/mysql"

	"walk-go/internal/config"
)

func isDuplicate(err error) bool {
	var mysqlErr *driver.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}

/**
 * @description 存储层统一错误出口。
 */
var (
	// ErrNotFound 表示按主键/唯一键查无记录。
	ErrNotFound = errors.New("record not found")
	// ErrDuplicate 表示唯一键冲突，由上层翻译为业务错误。
	ErrDuplicate = errors.New("duplicate key")
)

/**
 * @description MySQL 存储门面，承载连接池与各实体的读写方法。
 */
type Store struct {
	db *sql.DB
}

/**
 * @description 建立连接池、退避探活并执行版本化迁移。
 * @param {context.Context} ctx - 启动阶段上下文
 * @param {config.DB} cfg - 连接串与连接池参数
 * @return {*Store} 就绪的存储门面
 * @return {error} 探活或迁移最终失败时返回错误，由装配层决定中止
 */
func Open(ctx context.Context, cfg config.DB) (*Store, error) {
	handle, err := sql.Open("mysql", cfg.DSN)
	if err != nil {
		return nil, err
	}

	handle.SetMaxOpenConns(cfg.MaxOpen)
	handle.SetMaxIdleConns(cfg.MaxIdle)
	handle.SetConnMaxLifetime(5 * time.Minute)

	var pingErr error
	for i := 1; i <= 10; i++ {
		if pingErr = handle.PingContext(ctx); pingErr == nil {
			break
		}
		log.Printf("等待数据库就绪 (%d/10): %v", i, pingErr)
		select {
		case <-ctx.Done():
			_ = handle.Close()
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if pingErr != nil {
		_ = handle.Close()
		return nil, pingErr
	}

	if err := Migrate(ctx, handle); err != nil {
		_ = handle.Close()
		return nil, err
	}

	log.Println("MySQL 连接就绪，数据库迁移已完成")
	return &Store{db: handle}, nil
}

// Close 关闭连接池。
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

// DB 暴露底层连接池，供少数需要事务的调用方使用。
func (s *Store) DB() *sql.DB { return s.db }
