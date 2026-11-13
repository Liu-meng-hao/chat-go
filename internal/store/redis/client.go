// Package redisstore 提供 Redis 连接池、探活与降级开关。
package redisstore

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"

	"walk-go/internal/config"
)

/**
 * @description Redis 门面，承载连接与启用状态。
 * @details
 * 原因：CHAT_REDIS_REQUIRED=false 时需要一套统一的降级判定，避免每个调用点各自判断连接是否可用。
 * 实现：禁用时 Client() 返回 nil，调用方必须先看 Enabled()；禁用路径一律走本地降级逻辑，不静默吞掉错误。
 */
type Store struct {
	client  *redis.Client
	enabled bool
}

/**
 * @description 建立连接并退避探活。
 * @param {context.Context} ctx - 启动阶段上下文
 * @param {config.Redis} cfg - Redis 连接参数
 * @return {*Store} 连接门面；Required=false 且连接失败时返回禁用态而非错误
 * @return {error} Required=true 且探活失败时返回错误
 */
func Open(ctx context.Context, cfg config.Redis) (*Store, error) {
	client := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		PoolSize:     20,
		MaxRetries:   2,
	})

	var pingErr error
	for i := 1; i <= 10; i++ {
		pingErr = client.Ping(ctx).Err()
		if pingErr == nil {
			log.Println("Redis 连接就绪:", cfg.Addr)
			return &Store{client: client, enabled: true}, nil
		}
		log.Printf("等待 Redis 就绪 (%d/10): %v", i, pingErr)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}

	_ = client.Close()
	if cfg.Required {
		return nil, fmt.Errorf("Redis 不可用且 CHAT_REDIS_REQUIRED=true: %w", pingErr)
	}
	log.Printf("警告: Redis 不可用，进入降级模式（缓存/排名停用，消息队列直写 MySQL）: %v", pingErr)
	return &Store{enabled: false}, nil
}

/**
 * @description 供测试注入已有连接（如 miniredis）。
 */
func NewFromClient(client *redis.Client) *Store {
	return &Store{client: client, enabled: true}
}

// Enabled 报告 Redis 是否可用。
func (s *Store) Enabled() bool { return s != nil && s.enabled }

// Client 返回底层客户端；禁用时为 nil。
func (s *Store) Client() *redis.Client {
	if s == nil {
		return nil
	}
	return s.client
}

// Ping 探活，供生产者判定是否可从降级切回。
func (s *Store) Ping(ctx context.Context) error {
	if !s.Enabled() {
		return errors.New("redis disabled")
	}
	return s.client.Ping(ctx).Err()
}

// Close 关闭连接池。
func (s *Store) Close() error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Close()
}
