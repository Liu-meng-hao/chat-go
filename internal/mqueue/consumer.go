package mqueue

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"walk-go/internal/store/mysql"
	redisstore "walk-go/internal/store/redis"
)

const (
	// consumerGroupStart 用 "0" 建组，保证首次建组也能消费建组前已入队的消息。
	consumerGroupStart = "0"
	// reclaimIdle 是 PEL 消息被认领的空闲阈值。
	reclaimIdle = 60 * time.Second
	// maxDelivery 超过即转死信。
	maxDelivery = 3
)

/**
 * @description 消息消费者：消费组 + PEL 认领 + 批量幂等落库 + 死信。
 */
type Consumer struct {
	rd     *redisstore.Store
	db     *mysql.Store
	stream string
	group  string
	name   string
	batch  int
}

// NewConsumer 构造消费者。
func NewConsumer(rd *redisstore.Store, db *mysql.Store, batch int, group, name string) *Consumer {
	if batch <= 0 {
		batch = 200
	}
	return &Consumer{
		rd:     rd,
		db:     db,
		stream: redisstore.StreamMsg(),
		group:  group,
		name:   name,
		batch:  batch,
	}
}

/**
 * @description 启动消费循环，直到 ctx 取消。
 * @details 成功落库才 XACK；失败保留在 PEL，由 XAUTOCLAIM 重投。
 */
func (c *Consumer) Run(ctx context.Context) error {
	if !c.rd.Enabled() {
		log.Println("Redis 不可用，消费者不启动（消息走直写 MySQL 降级路径）")
		return nil
	}
	client := c.rd.Client()
	if err := client.XGroupCreateMkStream(ctx, c.stream, c.group, consumerGroupStart).Err(); err != nil {
		// 单行注释：BUSYGROUP 表示消费组已存在，属于正常启动路径。
		if !isBusyGroup(err) {
			return err
		}
	}

	batches := 0
	for ctx.Err() == nil {
		streams, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.group,
			Consumer: c.name,
			Streams:  []string{c.stream, ">"},
			Count:    int64(c.batch),
			Block:    2 * time.Second,
		}).Result()
		if errors.Is(err, redis.Nil) {
			c.reclaim(ctx)
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("XREADGROUP 失败，稍后重试: %v", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}
		for _, stream := range streams {
			c.handle(ctx, stream.Messages)
		}
		batches++
		if batches%30 == 0 {
			c.reclaim(ctx)
		}
	}
	return nil
}

/**
 * @description 批量落库成功后 ACK。
 * @details 一批一个事务语义：先整批插入，再按用户聚合更新计数；任一失败则整批不 ACK。
 */
func (c *Consumer) handle(ctx context.Context, messages []redis.XMessage) {
	if len(messages) == 0 {
		return
	}
	msgs := make([]mysql.Message, 0, len(messages))
	ids := make([]string, 0, len(messages))
	stats := make(map[uint64]mysql.UserPersistStat)

	for _, raw := range messages {
		ev, ok := EventFromMessage(raw)
		if !ok {
			ids = append(ids, raw.ID)
			continue
		}
		msgs = append(msgs, ev.ToMessage())
		ids = append(ids, raw.ID)
		stat := stats[ev.UserID]
		stat.Day = ev.Time()
		stat.Messages++
		stats[ev.UserID] = stat
	}

	if len(msgs) > 0 || len(stats) > 0 {
		// 单行注释：消息、日聚合、累计计数在同一事务提交；失败整批回滚且不 ACK，靠 uk_msg_id 安全重放。
		if err := c.db.PersistBatch(ctx, msgs, stats); err != nil {
			log.Printf("消息批量落库失败，保持未 ACK 等待重投: %v", err)
			return
		}
	}

	if err := c.rd.Client().XAck(ctx, c.stream, c.group, ids...).Err(); err != nil {
		log.Printf("XACK 失败，消息可能被重投: %v", err)
	}
}

/**
 * @description 认领超时未 ACK 的消息；投递次数超限转死信。
 */
func (c *Consumer) reclaim(ctx context.Context) {
	client := c.rd.Client()
	messages, _, err := client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   c.stream,
		Group:    c.group,
		Consumer: c.name,
		MinIdle:  reclaimIdle,
		Start:    "0-0",
		Count:    int64(c.batch),
	}).Result()
	if err != nil || len(messages) == 0 {
		return
	}

	counts := make(map[string]int64, len(messages))
	pending, err := client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: c.stream,
		Group:  c.group,
		Start:  "-",
		End:    "+",
		Count:  int64(c.batch),
	}).Result()
	if err == nil {
		for _, p := range pending {
			counts[p.ID] = p.RetryCount
		}
	}

	regular := make([]redis.XMessage, 0, len(messages))
	for _, m := range messages {
		if counts[m.ID] >= maxDelivery {
			if err := client.XAdd(ctx, &redis.XAddArgs{Stream: redisstore.StreamDLQ(), Values: m.Values}).Err(); err != nil {
				log.Printf("写入死信失败: %v", err)
				continue
			}
			_ = client.XAck(ctx, c.stream, c.group, m.ID).Err()
			log.Printf("消息投递 %d 次仍失败，已转入死信: %s", counts[m.ID], m.ID)
			continue
		}
		regular = append(regular, m)
	}
	c.handle(ctx, regular)
}

func isBusyGroup(err error) bool {
	return strings.Contains(err.Error(), "BUSYGROUP")
}
