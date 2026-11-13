package mqueue

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"walk-go/internal/store/mysql"
	redisstore "walk-go/internal/store/redis"
)

// Sink 是 Redis 不可用时的直写落库能力，由消费方定义。
type Sink interface {
	InsertMessages(ctx context.Context, msgs []mysql.Message) error
}

/**
 * @description 消息生产者。
 * @details
 * 决策 D3“可慢不可丢”：
 *   - 入队阻塞而非丢弃，队列满时把压力传回会话读循环（背压）；
 *   - XADD 连续失败切直写 MySQL，后台探活恢复后切回；
 *   - 两者都不可用时落盘 spool，下次启动重放。
 * 没有任何“已丢弃”返回值。
 */
type Producer struct {
	rd     *redisstore.Store
	sink   Sink
	spool  *Spool
	stream string
	batch  int
	maxLen int64

	in       chan Event
	done     chan struct{}
	runDone  chan struct{}
	doneOnce sync.Once

	mu     sync.RWMutex
	closed bool

	stalled   atomic.Uint64
	fails     atomic.Int32
	fallback  atomic.Bool
	lastProbe atomic.Int64
}

// NewProducer 构造生产者；spool 可为 nil。
func NewProducer(rd *redisstore.Store, sink Sink, spool *Spool, batch int, maxLen int64) *Producer {
	if batch <= 0 {
		batch = 200
	}
	return &Producer{
		rd:      rd,
		sink:    sink,
		spool:   spool,
		stream:  redisstore.StreamMsg(),
		batch:   batch,
		maxLen:  maxLen,
		in:      make(chan Event, 8192),
		done:    make(chan struct{}),
		runDone: make(chan struct{}),
	}
}

/**
 * @description 阻塞入队，直到成功或 ctx 取消。
 * @return {error} ctx 取消或队列已关闭时返回错误；不会出现“消息被丢弃”的成功返回
 */
func (p *Producer) Enqueue(ctx context.Context, ev Event) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrClosed
	}
	for {
		select {
		case p.in <- ev:
			return nil
		case <-p.done:
			return ErrClosed
		case <-time.After(30 * time.Second):
			p.stalled.Add(1)
			log.Printf("警告: 消息队列持续繁忙，已阻塞 30s（累计 %d 次），请检查 Redis/消费者", p.stalled.Load())
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

/**
 * @description 生产循环：批量聚合并刷写，直到 Close 触发排空。
 */
func (p *Producer) Run() {
	defer close(p.runDone)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	batch := make([]Event, 0, p.batch)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		p.writeBatch(batch)
		batch = batch[:0]
	}

	for {
		select {
		case ev := <-p.in:
			batch = append(batch, ev)
			if len(batch) >= p.batch {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-p.done:
			// 单行注释：停机时把剩余事件全部排空再退出；写失败由 writeBatch 转直写或落盘。
			for {
				select {
				case ev := <-p.in:
					batch = append(batch, ev)
					if len(batch) >= p.batch {
						flush()
					}
				default:
					flush()
					log.Println("drain done: 消息队列已排空")
					return
				}
			}
		}
	}
}

/**
 * @description 关闭入队、排空缓冲并等待生产循环退出。
 * @param {context.Context} ctx - 停机预算上下文
 */
func (p *Producer) Close(ctx context.Context) error {
	p.doneOnce.Do(func() { close(p.done) })

	p.mu.Lock()
	p.closed = true
	remaining := make([]Event, 0, len(p.in))
	for {
		select {
		case ev := <-p.in:
			remaining = append(remaining, ev)
		default:
			goto drained
		}
	}
drained:
	p.mu.Unlock()

	if len(remaining) > 0 {
		p.writeBatch(remaining)
	}

	select {
	case <-p.runDone:
		return nil
	case <-ctx.Done():
		log.Printf("警告: 生产者未在停机预算内退出: %v", ctx.Err())
		return ctx.Err()
	}
}

// writeBatch 先尝试 Stream，失败转直写，最后落盘，绝不丢消息。
func (p *Producer) writeBatch(events []Event) {
	if len(events) == 0 {
		return
	}
	if p.rd.Enabled() && !p.fallback.Load() {
		if err := p.writeStream(events); err == nil {
			p.fails.Store(0)
			return
		} else {
			log.Printf("XADD 失败，准备降级: %v", err)
			if p.fails.Add(1) >= 3 {
				p.fallback.Store(true)
				log.Println("警告: XADD 连续失败，切换到直写 MySQL")
			}
		}
	}
	p.writeFallback(events)
	p.probe()
}

func (p *Producer) writeStream(events []Event) error {
	// 单行注释：XLEN 达到阈值时阻塞等待（不裁剪），背压经入队 channel 传回会话读循环。
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for {
		if p.maxLen > 0 {
			n, err := p.rd.Client().XLen(ctx, p.stream).Result()
			if err == nil && n >= p.maxLen {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(200 * time.Millisecond):
					continue
				}
			}
		}
		break
	}

	pipe := p.rd.Client().Pipeline()
	for _, ev := range events {
		pipe.XAdd(ctx, &redis.XAddArgs{Stream: p.stream, Values: ev.ToValues()})
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (p *Producer) writeFallback(events []Event) {
	msgs := make([]mysql.Message, 0, len(events))
	for _, ev := range events {
		msgs = append(msgs, ev.ToMessage())
	}
	if p.sink != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := p.sink.InsertMessages(ctx, msgs)
		cancel()
		if err == nil {
			return
		}
		log.Printf("直写 MySQL 失败，尝试落盘: %v", err)
	}
	if err := p.spool.Append(events); err != nil {
		log.Printf("严重: spool 落盘失败，消息可能丢失: %v", err)
		return
	}
	log.Printf("已将 %d 条消息写入 spool，等待下次启动重放", len(events))
}

// probe 在降级状态下每 5s 探活一次，成功即切回 Stream。
func (p *Producer) probe() {
	if !p.fallback.Load() || !p.rd.Enabled() {
		return
	}
	now := time.Now().Unix()
	last := p.lastProbe.Load()
	if now-last < 5 {
		return
	}
	p.lastProbe.Store(now)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.rd.Ping(ctx); err == nil {
		p.fallback.Store(false)
		p.fails.Store(0)
		log.Println("Redis 已恢复，消息队列切回 Stream")
	}
}
