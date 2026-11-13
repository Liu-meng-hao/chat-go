package chat

import "strings"

/**
 * @description 解析后的命令。
 */
type Command struct {
	Name string
	Args []string
}

// supported 是命令白名单，未知命令统一归一为 unknown。
var supported = map[string]bool{
	"help": true,
	"top":  true,
	"rank": true,
	"me":   true,
	"nick": true,
	"quit": true,
}

/**
 * @description 把一行文本解析为命令或聊天内容（纯函数，零 IO）。
 * @return {Command, bool} 第二个返回值为 true 表示这是命令
 * @details 转义规则：以 "//" 开头视为普通消息，由会话层去掉一个 '/' 后广播，避免把路径类文本误当命令。
 */
func Parse(line string) (Command, bool) {
	if !strings.HasPrefix(line, "/") {
		return Command{}, false
	}
	if strings.HasPrefix(line, "//") {
		return Command{}, false
	}
	fields := strings.Fields(strings.TrimPrefix(line, "/"))
	if len(fields) == 0 {
		return Command{}, false
	}
	name := strings.ToLower(fields[0])
	if !supported[name] {
		return Command{Name: "unknown", Args: fields}, true
	}
	return Command{Name: name, Args: fields[1:]}, true
}

// Unescape 处理 "//" 转义：去掉一个前导斜杠，返回真正要广播的文本。
func Unescape(line string) string {
	if strings.HasPrefix(line, "//") {
		return line[1:]
	}
	return line
}
