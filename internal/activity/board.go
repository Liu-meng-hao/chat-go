package activity

// Board 表示榜单维度。
type Board int

const (
	// BoardDay 日榜（默认）。
	BoardDay Board = iota
	// BoardWeek 周榜，读时由七个日榜合并。
	BoardWeek
	// BoardAll 总榜。
	BoardAll
)

// String 返回展示用名称。
func (b Board) String() string {
	switch b {
	case BoardWeek:
		return "本周"
	case BoardAll:
		return "总榜"
	default:
		return "今日"
	}
}
