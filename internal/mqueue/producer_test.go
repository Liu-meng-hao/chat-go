package mqueue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"walk-go/internal/store/mysql"
	redisstore "walk-go/internal/store/redis"
)

type fakeSink struct {
	mu   sync.Mutex
	msgs []mysql.Message
	fail bool
}

func (f *fakeSink) InsertMessages(_ context.Context, msgs []mysql.Message) error {
	if f.fail {
		return errors.New("sink down")
	}
	f.mu.Lock()
	f.msgs = append(f.msgs, msgs...)
	f.mu.Unlock()
	return nil
}

func (f *fakeSink) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.msgs)
}

func ev(i int) Event {
	return Event{MsgID: "id-" + string(rune('a'+i)), UserID: uint64(i + 1), UserName: "u", Content: "c", TS: time.Now().UnixMilli()}
}

/**
 * @description Redis 禁用时应直接降级直写 MySQL，且 Close 前进入缓冲的消息一条不丢。
 */
func TestProducerFallbackDirectWrite(t *testing.T) {
	sink := &fakeSink{}
	p := NewProducer(&redisstore.Store{}, sink, nil, 2, 100)
	go p.Run()

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if err := p.Enqueue(ctx, ev(i)); err != nil {
			t.Fatalf("入队失败: %v", err)
		}
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Close(closeCtx); err != nil {
		t.Fatalf("关闭失败: %v", err)
	}
	if got := sink.count(); got != 5 {
		t.Fatalf("降级直写应写入 5 条，实际 %d", got)
	}
}

/**
 * @description 直写也失败时必须落盘 spool，并能在下次启动重放。
 */
func TestProducerSpoolAndReplay(t *testing.T) {
	spool := NewSpool(t.TempDir())
	sink := &fakeSink{fail: true}
	p := NewProducer(&redisstore.Store{}, sink, spool, 2, 100)
	go p.Run()

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := p.Enqueue(ctx, ev(i)); err != nil {
			t.Fatalf("入队失败: %v", err)
		}
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Close(closeCtx); err != nil {
		t.Fatalf("关闭失败: %v", err)
	}
	if sink.count() != 0 {
		t.Fatal("直写失败时不应有成功写入")
	}

	good := &fakeSink{}
	n, err := spool.Replay(context.Background(), good)
	if err != nil {
		t.Fatalf("重放失败: %v", err)
	}
	if n != 3 || good.count() != 3 {
		t.Fatalf("重放条数不符: n=%d sink=%d", n, good.count())
	}
}

func TestEnqueueAfterClose(t *testing.T) {
	p := NewProducer(&redisstore.Store{}, &fakeSink{}, nil, 2, 100)
	go p.Run()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatalf("关闭失败: %v", err)
	}
	if err := p.Enqueue(context.Background(), ev(0)); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭后入队应返回 ErrClosed，实际 %v", err)
	}
}
