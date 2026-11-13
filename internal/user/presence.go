package user

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	redisstore "walk-go/internal/store/redis"
)

// PresenceWindow 是判定在线的心跳窗口：90s 无心跳即视为离线。
const PresenceWindow = 90 * time.Second

/**
 * @description 在线状态，用带 score 的 ZSET 承载。
 * @details score 是最后心跳的 unix 秒；过期数据靠 ZREMRANGEBYSCORE 自愈，无需全量清理。
 */
type Presence struct {
	rd     *redisstore.Store
	window time.Duration
}

// NewPresence 构造在线状态服务。
func NewPresence(rd *redisstore.Store) *Presence {
	return &Presence{rd: rd, window: PresenceWindow}
}

// Touch 刷新心跳。
func (p *Presence) Touch(ctx context.Context, uid uint64) error {
	if !p.rd.Enabled() {
		return nil
	}
	return p.rd.Client().ZAdd(ctx, redisstore.Online(), redis.Z{
		Score:  float64(time.Now().Unix()),
		Member: strconv.FormatUint(uid, 10),
	}).Err()
}

// Leave 下线时移除在线标记。
func (p *Presence) Leave(ctx context.Context, uid uint64) error {
	if !p.rd.Enabled() {
		return nil
	}
	return p.rd.Client().ZRem(ctx, redisstore.Online(), strconv.FormatUint(uid, 10)).Err()
}

/**
 * @description 统计准实时在线人数。
 * @details 先剔除超过窗口的僵尸心跳，再取基数。
 */
func (p *Presence) Count(ctx context.Context) (int64, error) {
	if !p.rd.Enabled() {
		return 0, nil
	}
	key := redisstore.Online()
	cutoff := time.Now().Add(-p.window).Unix()
	if err := p.rd.Client().ZRemRangeByScore(ctx, key, "-inf", strconv.FormatInt(cutoff, 10)).Err(); err != nil {
		return 0, err
	}
	return p.rd.Client().ZCard(ctx, key).Result()
}

// IsOnline 判断单个用户是否在线。
func (p *Presence) IsOnline(ctx context.Context, uid uint64) (bool, error) {
	if !p.rd.Enabled() {
		return false, nil
	}
	score, err := p.rd.Client().ZScore(ctx, redisstore.Online(), strconv.FormatUint(uid, 10)).Result()
	if err != nil {
		return false, nil
	}
	return int64(score) >= time.Now().Add(-p.window).Unix(), nil
}

/**
 * @description 批量取在线标记，禁止在循环里逐条 ZSCORE。
 */
func (p *Presence) OnlineFlags(ctx context.Context, ids []uint64) map[uint64]bool {
	out := make(map[uint64]bool, len(ids))
	if !p.rd.Enabled() || len(ids) == 0 {
		return out
	}
	members := make([]string, 0, len(ids))
	for _, id := range ids {
		members = append(members, strconv.FormatUint(id, 10))
	}
	// 单行注释：用 pipeline 批量 ZSCORE；ZMScore 对缺失成员的类型表示不稳定，逐命令取结果更可控。
	pipe := p.rd.Client().Pipeline()
	cmds := make([]*redis.FloatCmd, 0, len(members))
	for _, member := range members {
		cmds = append(cmds, pipe.ZScore(ctx, redisstore.Online(), member))
	}
	_, _ = pipe.Exec(ctx)

	cutoff := time.Now().Add(-p.window).Unix()
	for i, cmd := range cmds {
		score, err := cmd.Result()
		if err != nil {
			continue
		}
		if int64(score) >= cutoff {
			out[ids[i]] = true
		}
	}
	return out
}
