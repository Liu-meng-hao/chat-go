package activity

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	redisstore "walk-go/internal/store/redis"
)

func newTestRanker(t *testing.T) *Ranker {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("启动 miniredis 失败: %v", err)
	}
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = client.Close()
		mr.Close()
	})
	return NewRanker(redisstore.NewFromClient(client), 10*time.Millisecond, time.Hour)
}

func TestRankerFlushAndTop(t *testing.T) {
	r := newTestRanker(t)
	ctx := context.Background()

	r.AddScore(1, 10)
	r.AddScore(2, 30)
	r.AddScore(2, 5)
	if err := r.Flush(ctx); err != nil {
		t.Fatalf("刷写失败: %v", err)
	}

	top, err := r.Top(ctx, BoardDay, 10)
	if err != nil {
		t.Fatalf("查榜失败: %v", err)
	}
	if len(top) != 2 || top[0].UserID != 2 || top[0].Score != 35 {
		t.Fatalf("日榜结果不符合预期: %+v", top)
	}

	rank, score, err := r.MyRank(ctx, BoardDay, 1)
	if err != nil {
		t.Fatalf("查名次失败: %v", err)
	}
	if rank != 2 || score != 10 {
		t.Fatalf("名次/分数不符合预期: %d/%d", rank, score)
	}

	if _, _, err := r.MyRank(ctx, BoardDay, 999); err != nil {
		t.Fatalf("未上榜用户不应报错: %v", err)
	}
}

func TestRankerWeekUnion(t *testing.T) {
	r := newTestRanker(t)
	ctx := context.Background()
	r.AddScore(3, 7)
	if err := r.Flush(ctx); err != nil {
		t.Fatalf("刷写失败: %v", err)
	}
	top, err := r.Top(ctx, BoardWeek, 5)
	if err != nil {
		t.Fatalf("周榜合并失败: %v", err)
	}
	if len(top) != 1 || top[0].UserID != 3 || top[0].Score != 7 {
		t.Fatalf("周榜结果不符合预期: %+v", top)
	}
}

func TestLoginBonusOncePerDay(t *testing.T) {
	r := newTestRanker(t)
	ctx := context.Background()
	now := time.Now()

	first, err := r.LoginBonus(ctx, 1, now)
	if err != nil || !first {
		t.Fatalf("首次首登应加分: %v/%v", first, err)
	}
	second, err := r.LoginBonus(ctx, 1, now)
	if err != nil || second {
		t.Fatalf("同日再次登录不应加分: %v/%v", second, err)
	}
}

func TestAllowMessage(t *testing.T) {
	r := newTestRanker(t)
	ctx := context.Background()

	for i := 0; i < int(MaxMessagesPerMinute); i++ {
		if !r.AllowMessage(ctx, 1, "msg-"+strconv.Itoa(i)) {
			t.Fatalf("第 %d 条应允许计分", i+1)
		}
	}
	if r.AllowMessage(ctx, 1, "over-limit") {
		t.Fatal("超过每分钟上限后不应计分")
	}

	// 单行注释：换一个用户验证 60s 内相同内容去重。
	if !r.AllowMessage(ctx, 2, "same") {
		t.Fatal("首次相同内容应允许")
	}
	if r.AllowMessage(ctx, 2, "same") {
		t.Fatal("重复内容不应再次计分")
	}
}

func TestRankerRebuild(t *testing.T) {
	r := newTestRanker(t)
	ctx := context.Background()
	if err := r.RebuildIfEmpty(ctx, []Entry{{UserID: 1, Score: 100}, {UserID: 2, Score: 50}}); err != nil {
		t.Fatalf("重建失败: %v", err)
	}
	rank, score, err := r.MyRank(ctx, BoardAll, 1)
	if err != nil || rank != 1 || score != 100 {
		t.Fatalf("重建结果不符: rank=%d score=%d err=%v", rank, score, err)
	}
	// 单行注释：非空时重建应为空操作，不覆盖已有数据。
	if err := r.RebuildIfEmpty(ctx, []Entry{{UserID: 9, Score: 1}}); err != nil {
		t.Fatalf("二次重建应跳过: %v", err)
	}
	top, _ := r.Top(ctx, BoardAll, 5)
	if len(top) != 2 {
		t.Fatalf("总榜不应被二次重建污染: %+v", top)
	}
}
