package user

import (
	"context"
	"math/rand"
	"strconv"
	"time"

	redisstore "walk-go/internal/store/redis"
)

// 单行注释：HASH 字段使用短名控制体积，一个用户约 150 字节。
const (
	fieldID        = "id"
	fieldUsername  = "u"
	fieldNickname  = "n"
	fieldAvatar    = "a"
	fieldBio       = "b"
	fieldStatus    = "s"
	fieldMessages  = "tm"
	fieldOnline    = "to"
	fieldCreatedAt = "ct"
	userMissTTL    = 60 * time.Second
	maxJitter      = 5 * time.Minute
)

/**
 * @description 资料缓存，负责编解码、空值缓存与 TTL 抖动。
 */
type Cache struct {
	rd  *redisstore.Store
	ttl time.Duration
}

// NewCache 构造缓存；Redis 禁用时全部方法退化为 no-op。
func NewCache(rd *redisstore.Store, ttl time.Duration) *Cache {
	return &Cache{rd: rd, ttl: ttl}
}

/**
 * @description 读取资料缓存。
 * @return {*Profile, bool} 命中且反序列化成功返回 true
 */
func (c *Cache) Get(ctx context.Context, id uint64) (*Profile, bool) {
	if !c.rd.Enabled() {
		return nil, false
	}
	values, err := c.rd.Client().HGetAll(ctx, redisstore.UserProfile(id)).Result()
	if err != nil || len(values) == 0 {
		return nil, false
	}
	rawID, ok := values[fieldID]
	if !ok {
		return nil, false
	}
	uid, err := strconv.ParseUint(rawID, 10, 64)
	if err != nil {
		return nil, false
	}
	p := &Profile{
		ID:        uid,
		Username:  values[fieldUsername],
		Nickname:  values[fieldNickname],
		AvatarURL: values[fieldAvatar],
		Bio:       values[fieldBio],
	}
	p.Status = uint8(parseUint(values[fieldStatus]))
	p.TotalMessages = parseUint(values[fieldMessages])
	p.TotalOnlineSeconds = parseUint(values[fieldOnline])
	if v, ok := values[fieldCreatedAt]; ok {
		if ts, err := strconv.ParseInt(v, 10, 64); err == nil {
			p.CreatedAt = time.Unix(ts, 0)
		}
	}
	return p, true
}

/**
 * @description 回填资料缓存，TTL 加 0~5 分钟抖动避免同批到期雪崩。
 */
func (c *Cache) Set(ctx context.Context, p *Profile) error {
	if !c.rd.Enabled() || p == nil {
		return nil
	}
	key := redisstore.UserProfile(p.ID)
	values := map[string]any{
		fieldID:        strconv.FormatUint(p.ID, 10),
		fieldUsername:  p.Username,
		fieldNickname:  p.Nickname,
		fieldAvatar:    p.AvatarURL,
		fieldBio:       p.Bio,
		fieldStatus:    strconv.FormatUint(uint64(p.Status), 10),
		fieldMessages:  strconv.FormatUint(p.TotalMessages, 10),
		fieldOnline:    strconv.FormatUint(p.TotalOnlineSeconds, 10),
		fieldCreatedAt: strconv.FormatInt(p.CreatedAt.Unix(), 10),
	}
	if err := c.rd.Client().HSet(ctx, key, values).Err(); err != nil {
		return err
	}
	ttl := c.ttl + time.Duration(rand.Int63n(int64(maxJitter)))
	return c.rd.Client().Expire(ctx, key, ttl).Err()
}

// SetMissing 写入 60s 空值缓存，防穿透。
func (c *Cache) SetMissing(ctx context.Context, id uint64) error {
	if !c.rd.Enabled() {
		return nil
	}
	return c.rd.Client().Set(ctx, redisstore.UserMiss(id), 1, userMissTTL).Err()
}

// IsMissing 判断空值缓存是否存在。
func (c *Cache) IsMissing(ctx context.Context, id uint64) bool {
	if !c.rd.Enabled() {
		return false
	}
	n, err := c.rd.Client().Exists(ctx, redisstore.UserMiss(id)).Result()
	return err == nil && n > 0
}

// Del 删除资料缓存。
func (c *Cache) Del(ctx context.Context, id uint64) error {
	if !c.rd.Enabled() {
		return nil
	}
	return c.rd.Client().Del(ctx, redisstore.UserProfile(id)).Err()
}

// SetUsernameID 缓存用户名到 id 的映射。
func (c *Cache) SetUsernameID(ctx context.Context, username string, id uint64) error {
	if !c.rd.Enabled() {
		return nil
	}
	return c.rd.Client().Set(ctx, redisstore.UserName(username), id, c.ttl).Err()
}

// GetUsernameID 读取用户名到 id 的映射。
func (c *Cache) GetUsernameID(ctx context.Context, username string) (uint64, bool) {
	if !c.rd.Enabled() {
		return 0, false
	}
	raw, err := c.rd.Client().Get(ctx, redisstore.UserName(username)).Result()
	if err != nil {
		return 0, false
	}
	id, err := strconv.ParseUint(raw, 10, 64)
	return id, err == nil
}

func parseUint(raw string) uint64 {
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0
	}
	return v
}
