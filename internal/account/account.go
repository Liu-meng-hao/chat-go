// Package account 负责账号的注册、登录与凭证格式校验。
package account

import (
	"database/sql"
	"errors"
	"regexp"

	// 单行注释：以具名方式导入，用于断言驱动返回的 *MySQLError 并识别唯一键冲突（错误码 1062）。
	driver "github.com/go-sql-driver/mysql"
	"golang.org/x/crypto/bcrypt"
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
 * @details 上层只需用 errors.Is 判定类型即可，无需感知驱动错误码等底层细节。
 */
var (
	ErrUsernameTaken  = errors.New("username already taken")
	ErrBadCredentials = errors.New("invalid username or password")
)

/**
 * @description 账号服务，持有数据库句柄。
 * @details 初版直接依赖具体连接池；当出现第二种存储实现或单测替身需求时，再将依赖反转为接口。
 */
type Service struct {
	db *sql.DB
}

func NewService(db *sql.DB) *Service {
	return &Service{db: db}
}

/**
 * @description 校验用户名格式。
 * @param {string} username - 用户输入的用户名
 * @return {bool} 是否合法
 */
func ValidUsername(username string) bool {
	return usernamePattern.MatchString(username)
}

/**
 * @description 校验密码长度。
 * @param {string} password - 用户输入的密码
 * @return {bool} 是否合法
 * @details 上限按字节计算，因为 bcrypt 截断的是字节而非字符。
 */
func ValidPassword(password string) bool {
	return len(password) >= minPasswordBytes && len(password) <= maxPasswordBytes
}

/**
 * @description 注册新账号，将 bcrypt 哈希写入 users 表。
 * @param {string} username - 用户输入的用户名
 * @param {string} password - 明文密码，函数内部立即哈希，绝不落库明文
 * @return {error} 成功为 nil；用户名重复返回 ErrUsernameTaken
 * @details
 * 原因：并发注册同一用户名时必须由数据库给出原子裁决，应用层的“先查再插”存在竞态窗口。
 * 实现：直接 INSERT，由 uk_username 唯一索引兜底；捕获 1062 错误码后翻译为业务错误。
 */
func (s *Service) Register(username, password string) error {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcryptCost)
	if err != nil {
		return err
	}

	// 单行注释：占位符传参，杜绝字符串拼接导致的 SQL 注入。
	_, err = s.db.Exec("INSERT INTO users (username, password_hash) VALUES (?, ?)", username, string(hash))
	if err != nil {
		var mysqlErr *driver.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
			return ErrUsernameTaken
		}
		return err
	}
	return nil
}

/**
 * @description 校验账号密码是否匹配。
 * @param {string} username - 用户输入的用户名
 * @param {string} password - 用户输入的明文密码
 * @return {error} 成功为 nil；账号不存在或密码错误统一返回 ErrBadCredentials
 * @details
 * 原因：若把“用户名不存在”和“密码错误”区分开反馈，攻击者可据此枚举出有效用户名。
 * 实现：两种情况统一归为 ErrBadCredentials，由上层输出同一句模糊提示。
 */
func (s *Service) Login(username, password string) error {
	var hash string
	err := s.db.QueryRow("SELECT password_hash FROM users WHERE username = ?", username).Scan(&hash)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBadCredentials
	}
	if err != nil {
		return err
	}

	// 单行注释：bcrypt 自带盐值比对，哈希串中已内含代价因子与随机盐，无需额外存储。
	if err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)); err != nil {
		return ErrBadCredentials
	}
	return nil
}
