package mysql

import (
	"context"
	"time"
)

/**
 * @description 活跃度日聚合的累加与重建查询。
 * @details score 是生成列，写入方只更新 messages / online_seconds / login_bonus，杜绝双写分叉。
 */
type UserScore struct {
	UserID uint64
	Score  int64
}

// AddActivityMessages 累加当日消息数。
func (s *Store) AddActivityMessages(ctx context.Context, userID uint64, day time.Time, n uint32) error {
	if n == 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO user_activity_daily (user_id, day, messages) VALUES (?, ?, ?)
		 ON DUPLICATE KEY UPDATE messages = messages + VALUES(messages)`,
		userID, day.Format("2006-01-02"), n)
	return err
}

// AddActivityOnlineSeconds 累加当日在线秒数。
func (s *Store) AddActivityOnlineSeconds(ctx context.Context, userID uint64, day time.Time, seconds uint32) error {
	if seconds == 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO user_activity_daily (user_id, day, online_seconds) VALUES (?, ?, ?)
		 ON DUPLICATE KEY UPDATE online_seconds = online_seconds + VALUES(online_seconds)`,
		userID, day.Format("2006-01-02"), seconds)
	return err
}

// MarkLoginBonus 标记当日首登（0/1），重复调用保持 1。
func (s *Store) MarkLoginBonus(ctx context.Context, userID uint64, day time.Time) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO user_activity_daily (user_id, day, login_bonus) VALUES (?, ?, 1)
		 ON DUPLICATE KEY UPDATE login_bonus = 1`,
		userID, day.Format("2006-01-02"))
	return err
}

// ActivityTotals 汇总每个用户的历史总分，供总榜重建。
func (s *Store) ActivityTotals(ctx context.Context) ([]UserScore, error) {
	rows, err := s.db.QueryContext(ctx,
		"SELECT user_id, SUM(score) FROM user_activity_daily GROUP BY user_id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []UserScore
	for rows.Next() {
		var row UserScore
		if err := rows.Scan(&row.UserID, &row.Score); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
