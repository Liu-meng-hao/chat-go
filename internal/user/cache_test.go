package user

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	redisstore "walk-go/internal/store/redis"
)

func newTestCache(t *testing.T) (*Cache, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("启动 miniredis 失败: %v", err)
	}
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	store := redisstore.NewFromClient(client)
	t.Cleanup(func() {
		_ = client.Close()
		mr.Close()
	})
	return NewCache(store, 10*time.Minute), mr
}

func TestCacheRoundTrip(t *testing.T) {
	cache, _ := newTestCache(t)
	ctx := context.Background()

	p := &Profile{
		ID:                 7,
		Username:           "alice",
		Nickname:           "爱丽丝",
		AvatarURL:          "https://example.com/a.png",
		Bio:                "hi",
		Status:             0,
		TotalMessages:      42,
		TotalOnlineSeconds: 3600,
		CreatedAt:          time.Unix(1700000000, 0),
	}
	if err := cache.Set(ctx, p); err != nil {
		t.Fatalf("写缓存失败: %v", err)
	}

	got, ok := cache.Get(ctx, p.ID)
	if !ok {
		t.Fatal("应命中缓存")
	}
	if got.Username != p.Username || got.Nickname != p.Nickname || got.TotalMessages != p.TotalMessages {
		t.Fatalf("缓存内容不一致: %+v", got)
	}
	if got.CreatedAt.Unix() != p.CreatedAt.Unix() {
		t.Fatalf("创建时间不一致: %d", got.CreatedAt.Unix())
	}

	if err := cache.Del(ctx, p.ID); err != nil {
		t.Fatalf("删缓存失败: %v", err)
	}
	if _, ok := cache.Get(ctx, p.ID); ok {
		t.Fatal("删除后不应命中")
	}
}

func TestCacheMissing(t *testing.T) {
	cache, _ := newTestCache(t)
	ctx := context.Background()

	if cache.IsMissing(ctx, 99) {
		t.Fatal("初始不应存在空值缓存")
	}
	if err := cache.SetMissing(ctx, 99); err != nil {
		t.Fatalf("写空值缓存失败: %v", err)
	}
	if !cache.IsMissing(ctx, 99) {
		t.Fatal("空值缓存应生效")
	}
}

func TestCacheDisabledStore(t *testing.T) {
	cache := NewCache(&redisstore.Store{}, time.Minute)
	ctx := context.Background()
	if _, ok := cache.Get(ctx, 1); ok {
		t.Fatal("禁用态不应命中")
	}
	if err := cache.Set(ctx, &Profile{ID: 1}); err != nil {
		t.Fatalf("禁用态写入应为 no-op: %v", err)
	}
	if cache.IsMissing(ctx, 1) {
		t.Fatal("禁用态不应有空值缓存")
	}
}
