// Package activity 实现活跃度计分与 Redis 榜单读写。
package activity

/**
 * @description 计分权重（决策 D2 冻结）。
 * @details 权重同时写进 user_activity_daily 的生成列；改权重必须“改常量 + 新增迁移 + 重算历史”。
 */
const (
	ScorePerMessage      int64 = 3
	ScorePerOnlineMinute int64 = 1
	ScorePerLogin        int64 = 5
	DailyScoreCap        int64 = 600
	MaxMessagesPerMinute int64 = 20
)

// MessageScore 返回单条有效消息的分数。
func MessageScore() int64 { return ScorePerMessage }

// ClampDaily 把单日消息分限制在日上限内。
func ClampDaily(current, delta int64) int64 {
	remain := DailyScoreCap - current
	if remain <= 0 {
		return 0
	}
	if delta > remain {
		return remain
	}
	return delta
}
