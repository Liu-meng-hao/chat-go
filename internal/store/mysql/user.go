package mysql

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

/**
 * @description 用户资料实体（不含 password_hash）。
 */
type User struct {
	ID                 uint64
	Username           string
	Nickname           string
	AvatarURL          string
	Bio                string
	Status             uint8
	TotalMessages      uint64
	TotalOnlineSeconds uint64
	LastLoginAt        *time.Time
	LastSeenAt         *time.Time
	CreatedAt          time.Time
}

// DisplayName 返回展示名：昵称为空时回退登录名。
func (u *User) DisplayName() string {
	if u.Nickname != "" {
		return u.Nickname
	}
	return u.Username
}

const userColumns = `id, username, nickname, avatar_url, bio, status,
	total_messages, total_online_seconds, last_login_at, last_seen_at, created_at`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanUser(row rowScanner) (*User, error) {
	var (
		u         User
		lastLogin sql.NullTime
		lastSeen  sql.NullTime
	)
	if err := row.Scan(&u.ID, &u.Username, &u.Nickname, &u.AvatarURL, &u.Bio, &u.Status,
		&u.TotalMessages, &u.TotalOnlineSeconds, &lastLogin, &lastSeen, &u.CreatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if lastLogin.Valid {
		t := lastLogin.Time
		u.LastLoginAt = &t
	}
	if lastSeen.Valid {
		t := lastSeen.Time
		u.LastSeenAt = &t
	}
	return &u, nil
}

/**
 * @description 注册时写入新用户，昵称默认等于登录名。
 * @return {uint64} 新用户 id
 * @return {error} 用户名冲突返回 ErrDuplicate
 */
func (s *Store) CreateUser(ctx context.Context, username, passwordHash, nickname string) (uint64, error) {
	res, err := s.db.ExecContext(ctx,
		"INSERT INTO users (username, nickname, password_hash) VALUES (?, ?, ?)",
		username, nickname, passwordHash)
	if err != nil {
		if isDuplicate(err) {
			return 0, ErrDuplicate
		}
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	return uint64(id), nil
}

/**
 * @description 按登录名取用户与口令哈希，供登录路径使用。
 */
func (s *Store) UserByUsername(ctx context.Context, username string) (*User, string, error) {
	row := s.db.QueryRowContext(ctx,
		"SELECT "+userColumns+", password_hash FROM users WHERE username = ?", username)
	var hash string
	u, err := scanUserWithHash(row, &hash)
	if err != nil {
		return nil, "", err
	}
	return u, hash, nil
}

func scanUserWithHash(row rowScanner, hash *string) (*User, error) {
	var (
		u         User
		lastLogin sql.NullTime
		lastSeen  sql.NullTime
	)
	if err := row.Scan(&u.ID, &u.Username, &u.Nickname, &u.AvatarURL, &u.Bio, &u.Status,
		&u.TotalMessages, &u.TotalOnlineSeconds, &lastLogin, &lastSeen, &u.CreatedAt, hash); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if lastLogin.Valid {
		t := lastLogin.Time
		u.LastLoginAt = &t
	}
	if lastSeen.Valid {
		t := lastSeen.Time
		u.LastSeenAt = &t
	}
	return &u, nil
}

// UserByID 按主键取用户。
func (s *Store) UserByID(ctx context.Context, id uint64) (*User, error) {
	row := s.db.QueryRowContext(ctx, "SELECT "+userColumns+" FROM users WHERE id = ?", id)
	return scanUser(row)
}

/**
 * @description 批量取用户，供排行榜一次补全资料，避免 N 次查询。
 */
func (s *Store) UserByIDs(ctx context.Context, ids []uint64) (map[uint64]*User, error) {
	out := make(map[uint64]*User, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, 0, len(ids))
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := s.db.QueryContext(ctx, "SELECT "+userColumns+" FROM users WHERE id IN ("+placeholders+")", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, err
		}
		out[u.ID] = u
	}
	return out, rows.Err()
}

// UpdateNickname 修改昵称。
func (s *Store) UpdateNickname(ctx context.Context, id uint64, nickname string) error {
	_, err := s.db.ExecContext(ctx,
		"UPDATE users SET nickname = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?", nickname, id)
	return err
}

// UpdateProfile 修改昵称/头像/签名。
func (s *Store) UpdateProfile(ctx context.Context, id uint64, nickname, avatarURL, bio string) error {
	_, err := s.db.ExecContext(ctx,
		"UPDATE users SET nickname = ?, avatar_url = ?, bio = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
		nickname, avatarURL, bio, id)
	return err
}

// TouchLogin 记录最近登录与活跃时间。
func (s *Store) TouchLogin(ctx context.Context, id uint64, at time.Time) error {
	_, err := s.db.ExecContext(ctx,
		"UPDATE users SET last_login_at = ?, last_seen_at = ? WHERE id = ?", at, at, id)
	return err
}

// TouchSeen 刷新最近活跃时间。
func (s *Store) TouchSeen(ctx context.Context, id uint64, at time.Time) error {
	_, err := s.db.ExecContext(ctx, "UPDATE users SET last_seen_at = ? WHERE id = ?", at, id)
	return err
}

// AddCounters 累加累计消息数与在线秒数。
func (s *Store) AddCounters(ctx context.Context, id uint64, messages, onlineSeconds uint64) error {
	_, err := s.db.ExecContext(ctx,
		"UPDATE users SET total_messages = total_messages + ?, total_online_seconds = total_online_seconds + ? WHERE id = ?",
		messages, onlineSeconds, id)
	return err
}
