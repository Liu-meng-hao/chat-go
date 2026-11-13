package mysql

import (
	"context"
	"strings"
	"time"
)

/**
 * @description 待持久化的聊天消息。
 * @property {string} MsgID - 服务端生成的 ULID，作为幂等键
 * @property {uint64} SenderID - 发送者 id
 * @property {string} SenderName - 发送时的展示名快照
 * @property {string} Content - 正文
 * @property {uint8} Kind - 0 聊天 / 1 系统 / 2 离线补发
 * @property {time.Time} CreatedAt - 由消息自身的毫秒时间戳还原，不使用消费时间
 */
type Message struct {
	MsgID      string
	SenderID   uint64
	SenderName string
	Content    string
	Kind       uint8
	CreatedAt  time.Time
}

/**
 * @description 批次落库需要同步更新的用户维度统计。
 */
type UserPersistStat struct {
	Day      time.Time
	Messages uint32
}

/**
 * @description 在单个事务内完成消息幂等插入与用户计数/日聚合累加。
 * @details
 * 原因：三张表的写入必须同生共死。若消息插入成功而计数失败，重投时会因 uk_msg_id 跳过插入，
 *       却把计数再加一遍，造成永久性重复统计。
 * 实现：同一 tx 内执行，失败整体回滚；调用方只在成功后才 XACK。
 */
func (s *Store) PersistBatch(ctx context.Context, msgs []Message, stats map[uint64]UserPersistStat) error {
	if len(msgs) == 0 && len(stats) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if len(msgs) > 0 {
		query, args := buildInsertMessages(msgs)
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			return err
		}
	}
	for uid, stat := range stats {
		if stat.Messages > 0 {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO user_activity_daily (user_id, day, messages) VALUES (?, ?, ?)
				 ON DUPLICATE KEY UPDATE messages = messages + VALUES(messages)`,
				uid, stat.Day.Format("2006-01-02"), stat.Messages); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx,
			"UPDATE users SET total_messages = total_messages + ? WHERE id = ?",
			stat.Messages, uid); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func buildInsertMessages(msgs []Message) (string, []any) {
	const cols = 6
	placeholders := strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?),", len(msgs)), ",")
	args := make([]any, 0, len(msgs)*cols)
	for _, m := range msgs {
		args = append(args, m.MsgID, m.SenderID, m.SenderName, m.Content, m.Kind, m.CreatedAt)
	}
	return "INSERT INTO messages (msg_id, sender_id, sender_name, content, kind, created_at) VALUES " +
		placeholders + " ON DUPLICATE KEY UPDATE msg_id = msg_id", args
}

/**
 * @description 批量幂等插入消息。
 * @details ON DUPLICATE KEY UPDATE msg_id = msg_id 让重复投递成为空操作，uk_msg_id 是最终防线。
 */
func (s *Store) InsertMessages(ctx context.Context, msgs []Message) error {
	if len(msgs) == 0 {
		return nil
	}
	query, args := buildInsertMessages(msgs)
	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

/**
 * @description 按时间倒序取最近若干条消息，供后续历史回看扩展。
 */
func (s *Store) RecentMessages(ctx context.Context, limit int) ([]Message, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx,
		"SELECT msg_id, sender_id, sender_name, content, kind, created_at FROM messages ORDER BY id DESC LIMIT ?", limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Message, 0, limit)
	for rows.Next() {
		var m Message
		if err := rows.Scan(&m.MsgID, &m.SenderID, &m.SenderName, &m.Content, &m.Kind, &m.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
