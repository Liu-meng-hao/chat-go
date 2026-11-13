package mysql

import (
	"context"
	"time"
)

/**
 * @description 会话关闭原因，与 user_sessions.close_reason 对齐。
 */
const (
	CloseNormal   uint8 = 0
	CloseNetwork  uint8 = 1
	CloseReplaced uint8 = 2
	CloseShutdown uint8 = 3
)

// OpenSession 记录一次登录，返回会话 id。
func (s *Store) OpenSession(ctx context.Context, userID uint64, clientIP string, at time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		"INSERT INTO user_sessions (user_id, login_at, client_ip) VALUES (?, ?, ?)",
		userID, at, clientIP)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// CloseSession 结算会话时长。
func (s *Store) CloseSession(ctx context.Context, sessionID int64, at time.Time, durationSec uint32, reason uint8) error {
	_, err := s.db.ExecContext(ctx,
		"UPDATE user_sessions SET logout_at = ?, duration_sec = ?, close_reason = ? WHERE id = ?",
		at, durationSec, reason, sessionID)
	return err
}

/**
 * @description 启动时收敛上次进程遗留的未闭合会话。
 * @return {int64} 被关闭的会话数
 */
func (s *Store) CloseStaleSessions(ctx context.Context, at time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		"UPDATE user_sessions SET logout_at = ?, close_reason = ? WHERE logout_at IS NULL",
		at, CloseShutdown)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
