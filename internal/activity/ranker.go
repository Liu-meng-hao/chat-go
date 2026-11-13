package activity

import (
	"context"
	"errors"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	redisstore "walk-go/internal/store/redis"
)

/**
 * @description 排名服务错误。
 */
var ErrUnavailable = errors.New("排名服务暂不可用")

/**
 * @description 榜单条目。
 */
type Entry struct {
	UserID uint64
	Score  int64
}

/**
 * @description 活跃度排名器。
 * @details
 * 写入路径永不阻塞会话：只改内存 map（键为 userID，条目上限即在线人数），定时批量 pipeline 刷写；
 * 刷写失败保留增量继续重试，不丢分（决策 D3 的同一原则）。
 */
type Ranker struct {
	rd         *redisstore.Store
	flushEvery time.Duration
	dayTTL     time.Duration

	mu  sync.Mutex
	buf map[uint64]int64
}

// NewRanker 构造排名器。
func NewRanker(rd *redisstore.Store, flushEvery, dayTTL time.Duration) *Ranker {
	return &Ranker{
		rd:         rd,
		flushEvery: flushEvery,
		dayTTL:     dayTTL,
		buf:        make(map[uint64]int64),
	}
}

// Enabled 报告排名能力是否可用。
func (r *Ranker) Enabled() bool { return r.rd.Enabled() }

/**
 * @description 防刷判定：每分钟 20 条上限 + 60s 内相同内容去重。
 * @return {bool} true 表示本条消息可以计分
 * @details Redis 不可用时返回 true，但此时排名本身也不可用，不会造成刷榜。
 */
func (r *Ranker) AllowMessage(ctx context.Context, uid uint64, content string) bool {
	if !r.rd.Enabled() {
		return true
	}
	client := r.rd.Client()
	minute := time.Now().Unix() / 60
	key := redisstore.RateLimitMsg(uid, minute)
	n, err := client.Incr(ctx, key).Result()
	if err != nil {
		return true
	}
	if n == 1 {
		client.Expire(ctx, key, 2*time.Minute)
	}
	if n > MaxMessagesPerMinute {
		return false
	}
	ok, err := client.SetNX(ctx, redisstore.RateLimitDup(uid, content), 1, 60*time.Second).Result()
	if err != nil {
		return true
	}
	return ok
}

// AddScore 只写内存，永不阻塞会话。
func (r *Ranker) AddScore(uid uint64, delta int64) {
	if delta == 0 {
		return
	}
	r.mu.Lock()
	r.buf[uid] += delta
	r.mu.Unlock()
}

// Run 定时刷写缓冲，退出时由外部调用 Flush 收尾。
func (r *Ranker) Run(ctx context.Context) {
	ticker := time.NewTicker(r.flushEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.Flush(ctx); err != nil {
				log.Printf("排名缓冲刷写失败，保留增量等待重试: %v", err)
			}
		}
	}
}

/**
 * @description 把内存增量刷入日榜与总榜。
 * @details 失败时把快照合并回缓冲，保证下一次 tick 重试时不丢分。
 */
func (r *Ranker) Flush(ctx context.Context) error {
	if !r.rd.Enabled() {
		return ErrUnavailable
	}
	r.mu.Lock()
	if len(r.buf) == 0 {
		r.mu.Unlock()
		return nil
	}
	snapshot := r.buf
	r.buf = make(map[uint64]int64, len(snapshot))
	r.mu.Unlock()

	now := time.Now()
	dayKey := redisstore.RankDay(now)
	allKey := redisstore.RankAll()

	pipe := r.rd.Client().Pipeline()
	for uid, delta := range snapshot {
		member := strconv.FormatUint(uid, 10)
		pipe.ZIncrBy(ctx, dayKey, float64(delta), member)
		pipe.ZIncrBy(ctx, allKey, float64(delta), member)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		r.mergeBack(snapshot)
		return err
	}
	r.rd.Client().Expire(ctx, dayKey, r.dayTTL)
	return nil
}

func (r *Ranker) mergeBack(snapshot map[uint64]int64) {
	r.mu.Lock()
	for uid, delta := range snapshot {
		r.buf[uid] += delta
	}
	r.mu.Unlock()
}

/**
 * @description 查询榜单前 n 名。
 * @param {Board} b - 榜单维度
 * @param {int} n - 期望条数
 */
func (r *Ranker) Top(ctx context.Context, b Board, n int) ([]Entry, error) {
	if !r.rd.Enabled() {
		return nil, ErrUnavailable
	}
	key, err := r.boardKey(ctx, b, time.Now())
	if err != nil {
		return nil, err
	}
	if key == "" || n <= 0 {
		return nil, nil
	}
	items, err := r.rd.Client().ZRevRangeWithScores(ctx, key, 0, int64(n-1)).Result()
	if err != nil {
		return nil, err
	}
	out := make([]Entry, 0, len(items))
	for _, z := range items {
		member, ok := z.Member.(string)
		if !ok {
			continue
		}
		uid, err := strconv.ParseUint(member, 10, 64)
		if err != nil {
			continue
		}
		out = append(out, Entry{UserID: uid, Score: int64(z.Score)})
	}
	return out, nil
}

/**
 * @description 取榜单指定 0 基下标的条目，用于“再发几条可超越前一名”。
 */
func (r *Ranker) EntryAt(ctx context.Context, b Board, index int64) (Entry, bool, error) {
	if !r.rd.Enabled() || index < 0 {
		return Entry{}, false, nil
	}
	key, err := r.boardKey(ctx, b, time.Now())
	if err != nil || key == "" {
		return Entry{}, false, err
	}
	items, err := r.rd.Client().ZRevRangeWithScores(ctx, key, index, index).Result()
	if err != nil {
		return Entry{}, false, err
	}
	if len(items) == 0 {
		return Entry{}, false, nil
	}
	member, ok := items[0].Member.(string)
	if !ok {
		return Entry{}, false, nil
	}
	uid, err := strconv.ParseUint(member, 10, 64)
	if err != nil {
		return Entry{}, false, nil
	}
	return Entry{UserID: uid, Score: int64(items[0].Score)}, true, nil
}

/**
 * @description 查询某用户的名次与分数。
 * @return {int64} rank 为 1 基名次；未上榜返回 -1
 */
func (r *Ranker) MyRank(ctx context.Context, b Board, uid uint64) (int64, int64, error) {
	if !r.rd.Enabled() {
		return -1, 0, ErrUnavailable
	}
	key, err := r.boardKey(ctx, b, time.Now())
	if err != nil {
		return -1, 0, err
	}
	member := strconv.FormatUint(uid, 10)
	rank, err := r.rd.Client().ZRevRank(ctx, key, member).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return -1, 0, nil
		}
		return -1, 0, err
	}
	score, err := r.rd.Client().ZScore(ctx, key, member).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return rank + 1, 0, nil
		}
		return -1, 0, err
	}
	return rank + 1, int64(score), nil
}

// LoginBonus 每日首登加分去重，返回是否本次真正加分。
func (r *Ranker) LoginBonus(ctx context.Context, uid uint64, t time.Time) (bool, error) {
	if !r.rd.Enabled() {
		return false, ErrUnavailable
	}
	ok, err := r.rd.Client().SetNX(ctx, redisstore.LoginDaily(uid, redisstore.Day(t)), 1, 26*time.Hour).Result()
	if err != nil {
		return false, err
	}
	return ok, nil
}

/**
 * @description 总榜为空时从 MySQL 聚合结果重建。
 * @details SETNX 抢锁避免多副本同时重建（决策 D1 下仍保留，成本极低）。
 */
func (r *Ranker) RebuildIfEmpty(ctx context.Context, totals []Entry) error {
	if !r.rd.Enabled() {
		return ErrUnavailable
	}
	client := r.rd.Client()
	allKey := redisstore.RankAll()
	card, err := client.ZCard(ctx, allKey).Result()
	if err != nil {
		return err
	}
	if card > 0 {
		return nil
	}
	ok, err := client.SetNX(ctx, redisstore.RankRebuilt, 1, 60*time.Second).Result()
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	const batch = 500
	for start := 0; start < len(totals); start += batch {
		end := start + batch
		if end > len(totals) {
			end = len(totals)
		}
		zs := make([]redis.Z, 0, end-start)
		for _, e := range totals[start:end] {
			zs = append(zs, redis.Z{Score: float64(e.Score), Member: strconv.FormatUint(e.UserID, 10)})
		}
		if err := client.ZAdd(ctx, allKey, zs...).Err(); err != nil {
			return err
		}
	}
	log.Printf("总榜重建完成，共 %d 个用户", len(totals))
	return nil
}

// boardKey 返回榜单对应的 Redis key；周榜读时合并七个日榜。
func (r *Ranker) boardKey(ctx context.Context, b Board, now time.Time) (string, error) {
	switch b {
	case BoardDay:
		return redisstore.RankDay(now), nil
	case BoardAll:
		return redisstore.RankAll(), nil
	case BoardWeek:
		dest := redisstore.RankWeek(now)
		keys := redisstore.DayKeysOfWeek(now)
		n, err := r.rd.Client().ZUnionStore(ctx, dest, &redis.ZStore{Keys: keys, Aggregate: "SUM"}).Result()
		if err != nil {
			return "", err
		}
		if n == 0 {
			return "", nil
		}
		r.rd.Client().Expire(ctx, dest, 10*time.Minute)
		return dest, nil
	default:
		return redisstore.RankDay(now), nil
	}
}
