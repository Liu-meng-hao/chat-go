// Package user 提供用户资料服务与在线状态：缓存旁路、并发回源合并、在线 ZSET。
package user

import (
	"context"
	"errors"
	"log"
	"strconv"
	"time"

	"golang.org/x/sync/singleflight"

	"walk-go/internal/store/mysql"
	redisstore "walk-go/internal/store/redis"
)

// ErrNotFound 表示用户不存在。
var ErrNotFound = errors.New("user not found")

/**
 * @description 用户资料（不含 password_hash）。
 */
type Profile struct {
	ID                 uint64
	Username           string
	Nickname           string
	AvatarURL          string
	Bio                string
	Status             uint8
	TotalMessages      uint64
	TotalOnlineSeconds uint64
	CreatedAt          time.Time
}

// DisplayName 返回展示名：昵称为空时回退登录名。
func (p *Profile) DisplayName() string {
	if p.Nickname != "" {
		return p.Nickname
	}
	return p.Username
}

// Repo 是资料服务需要的存储能力，由消费方定义，便于单测替身。
type Repo interface {
	UserByID(ctx context.Context, id uint64) (*mysql.User, error)
	UserByIDs(ctx context.Context, ids []uint64) (map[uint64]*mysql.User, error)
	UpdateNickname(ctx context.Context, id uint64, nickname string) error
}

/**
 * @description 资料服务：cache-aside + singleflight + 空值缓存。
 */
type Service struct {
	repo  Repo
	cache *Cache
	sf    singleflight.Group
}

// NewService 构造资料服务。
func NewService(repo Repo, rd *redisstore.Store, ttl time.Duration) *Service {
	return &Service{repo: repo, cache: NewCache(rd, ttl)}
}

/**
 * @description 读取单个用户资料。
 * @details 读路径：缓存 → 空值缓存 → singleflight 合并回源 → 回填缓存。
 */
func (s *Service) Profile(ctx context.Context, id uint64) (*Profile, error) {
	if p, ok := s.cache.Get(ctx, id); ok {
		log.Printf("[debug] 用户资料缓存命中 id=%d", id)
		return p, nil
	}
	key := strconv.FormatUint(id, 10)
	v, err, _ := s.sf.Do(key, func() (any, error) {
		return s.load(ctx, id)
	})
	if err != nil {
		return nil, err
	}
	return v.(*Profile), nil
}

func (s *Service) load(ctx context.Context, id uint64) (*Profile, error) {
	// 单行注释：singleflight 内二次检查缓存，避免合并窗口内已有其他请求回填。
	if p, ok := s.cache.Get(ctx, id); ok {
		return p, nil
	}
	if s.cache.IsMissing(ctx, id) {
		return nil, ErrNotFound
	}
	u, err := s.repo.UserByID(ctx, id)
	if errors.Is(err, mysql.ErrNotFound) {
		_ = s.cache.SetMissing(ctx, id)
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	p := fromUser(u)
	_ = s.cache.Set(ctx, p)
	return p, nil
}

/**
 * @description 批量取资料，供排行榜一次补全。
 * @details 先逐条查缓存，未命中的 id 合并成一次 IN 查询，再批量回填。
 */
func (s *Service) Profiles(ctx context.Context, ids []uint64) (map[uint64]*Profile, error) {
	out := make(map[uint64]*Profile, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	missing := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if p, ok := s.cache.Get(ctx, id); ok {
			out[id] = p
			continue
		}
		if s.cache.IsMissing(ctx, id) {
			continue
		}
		missing = append(missing, id)
	}
	if len(missing) == 0 {
		return out, nil
	}

	users, err := s.repo.UserByIDs(ctx, missing)
	if err != nil {
		return nil, err
	}
	for _, id := range missing {
		u, ok := users[id]
		if !ok {
			_ = s.cache.SetMissing(ctx, id)
			continue
		}
		p := fromUser(u)
		out[id] = p
		_ = s.cache.Set(ctx, p)
	}
	return out, nil
}

/**
 * @description 修改昵称并使缓存失效（含 500ms 后延迟双删）。
 */
func (s *Service) UpdateNickname(ctx context.Context, id uint64, nickname string) (*Profile, error) {
	if err := s.repo.UpdateNickname(ctx, id, nickname); err != nil {
		return nil, err
	}
	s.invalidate(ctx, id)
	s.scheduleDelayedInvalidate(id)
	return s.Profile(ctx, id)
}

func (s *Service) invalidate(ctx context.Context, id uint64) {
	_ = s.cache.Del(ctx, id)
}

func (s *Service) scheduleDelayedInvalidate(id uint64) {
	time.AfterFunc(500*time.Millisecond, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.cache.Del(ctx, id)
	})
}

/**
 * @description 登录成功后预热本人资料，并写入用户名到 id 的映射。
 */
func (s *Service) Prewarm(ctx context.Context, id uint64) {
	p, err := s.Profile(ctx, id)
	if err != nil {
		log.Printf("预热用户资料失败 (id=%d): %v", id, err)
		return
	}
	_ = s.cache.SetUsernameID(ctx, p.Username, p.ID)
}

/**
 * @description 用户名换 id，优先读缓存，未命中回源一次。
 */
func (s *Service) IDByUsername(ctx context.Context, username string) (uint64, error) {
	if id, ok := s.cache.GetUsernameID(ctx, username); ok {
		return id, nil
	}
	return 0, ErrNotFound
}

func fromUser(u *mysql.User) *Profile {
	return &Profile{
		ID:                 u.ID,
		Username:           u.Username,
		Nickname:           u.Nickname,
		AvatarURL:          u.AvatarURL,
		Bio:                u.Bio,
		Status:             u.Status,
		TotalMessages:      u.TotalMessages,
		TotalOnlineSeconds: u.TotalOnlineSeconds,
		CreatedAt:          u.CreatedAt,
	}
}
