// Package account 负责账号的注册、登录与凭证格式校验。
package account

import (
	"context"
	"errors"
	"regexp"

	"golang.org/x/crypto/bcrypt"

	"walk-go/internal/store/mysql"
)

/**
 * @description 用户名格式约束。
 * @details
 * 原因：用户名会直接进入广播视图与 SQL 参数，需限制字符集以消除空白符、控制字符带来的展示与校验歧义。
 * 实现：仅允许 3-32 位的字母、数字、下划线；配合 utf8mb4_bin 排序规则保证大小写敏感。
 */
var usernamePattern = regexp.MustCompile(`^[A-Za-z0-9_]{3,32}$`)

const (
	// 单行注释：bcrypt 的明文入参硬上限为 72 字节，超出部分会被静默忽略，必须在入口拦截否则等于缩短了密码。
	maxPasswordBytes = 72
	// 单行注释：密码最短长度，避免弱口令。
	minPasswordBytes = 6
	// 单行注释：bcrypt 代价因子。12 表示单次哈希约 2^12 轮，兼顾抗爆破与登录延迟。
	bcryptCost = 12
)

/**
 * @description 认证层的统一错误出口。
 */
var (
	ErrUsernameTaken  = errors.New("username already taken")
	ErrBadCredentials = errors.New("invalid username or password")
)

/**
 * @description 认证通过后的身份快照。
 */
type Identity struct {
	ID       uint64
	Username string
	Nickname string
	Status   uint8
}

// DisplayName 返回展示名。
func (i *Identity) DisplayName() string {
	if i.Nickname != "" {
		return i.Nickname
	}
	return i.Username
}

/**
 * @description 账号服务，依赖存储门面而非具体连接池。
 */
type Service struct {
	store *mysql.Store
}

func NewService(store *mysql.Store) *Service {
	return &Service{store: store}
}

/**
 * @description 校验用户名格式。
 */
func ValidUsername(username string) bool {
	return usernamePattern.MatchString(username)
}

/**
 * @description 校验密码长度。
 * @details 上限按字节计算，因为 bcrypt 截断的是字节而非字符。
 */
func ValidPassword(password string) bool {
	return len(password) >= minPasswordBytes && len(password) <= maxPasswordBytes
}

/**
 * @description 注册新账号并返回身份快照。
 * @details 用户名重复由 uk_username 唯一索引原子裁决，存储层错误翻译为 ErrUsernameTaken。
 */
func (s *Service) Register(ctx context.Context, username, password string) (*Identity, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcryptCost)
	if err != nil {
		return nil, err
	}
	id, err := s.store.CreateUser(ctx, username, string(hash), username)
	if err != nil {
		if errors.Is(err, mysql.ErrDuplicate) {
			return nil, ErrUsernameTaken
		}
		return nil, err
	}
	return &Identity{ID: id, Username: username, Nickname: username}, nil
}

/**
 * @description 校验账号密码并返回身份快照。
 * @details 登录路径保持直查 MySQL，不读缓存：安全边界清晰，也避免改密码后的旧哈希问题。
 */
func (s *Service) Login(ctx context.Context, username, password string) (*Identity, error) {
	u, hash, err := s.store.UserByUsername(ctx, username)
	if err != nil {
		if errors.Is(err, mysql.ErrNotFound) {
			return nil, ErrBadCredentials
		}
		return nil, err
	}
	if err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)); err != nil {
		return nil, ErrBadCredentials
	}
	return &Identity{
		ID:       u.ID,
		Username: u.Username,
		Nickname: u.Nickname,
		Status:   u.Status,
	}, nil
}
