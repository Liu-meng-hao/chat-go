package chat

import (
	"fmt"
	"strings"
)

/**
 * @description 榜单视图的一行。
 */
type RankRow struct {
	Rank   int
	Name   string
	Score  int64
	Online bool
}

/**
 * @description 资料卡视图（不依赖 user 包，保持 chat 零项目依赖）。
 */
type ProfileView struct {
	Username      string
	Nickname      string
	Avatar        string
	Bio           string
	TotalMessages uint64
	TotalOnline   uint64
}

// RenderTop 拼装多行排行榜文本。
func RenderTop(title string, rows []RankRow) string {
	var b strings.Builder
	fmt.Fprintf(&b, "=========== 活跃度排行榜 · %s ===========\n", title)
	if len(rows) == 0 {
		b.WriteString("  暂无上榜数据\n")
	}
	for _, row := range rows {
		name := row.Name
		mark := ""
		if row.Online {
			mark = "   [在线]"
		}
		fmt.Fprintf(&b, "%3d. %-10s %6d 分%s\n", row.Rank, name, row.Score, mark)
	}
	b.WriteString("==========================================")
	return b.String()
}

// RenderRank 拼装我的今日/总榜名次。
func RenderRank(dayRank, dayScore, allRank, allScore int64) string {
	day := "未上榜"
	if dayRank > 0 {
		day = fmt.Sprintf("第 %d 名", dayRank)
	}
	all := "未上榜"
	if allRank > 0 {
		all = fmt.Sprintf("第 %d 名", allRank)
	}
	return fmt.Sprintf("我的排名: 今日 %s（%d 分） / 总榜 %s（%d 分）", day, dayScore, all, allScore)
}

// RenderMe 拼装资料卡。
func RenderMe(v ProfileView) string {
	name := v.Nickname
	if name == "" {
		name = v.Username
	}
	bio := v.Bio
	if bio == "" {
		bio = "(未设置)"
	}
	avatar := v.Avatar
	if avatar == "" {
		avatar = "(未设置)"
	}
	var b strings.Builder
	b.WriteString("=========== 我的资料 ===========\n")
	fmt.Fprintf(&b, "  登录名: %s\n", v.Username)
	fmt.Fprintf(&b, "  昵称:   %s\n", name)
	fmt.Fprintf(&b, "  签名:   %s\n", bio)
	fmt.Fprintf(&b, "  头像:   %s\n", avatar)
	fmt.Fprintf(&b, "  累计消息: %d 条\n", v.TotalMessages)
	fmt.Fprintf(&b, "  累计在线: %d 分钟\n", v.TotalOnline/60)
	b.WriteString("================================")
	return b.String()
}

// RenderHelp 返回命令列表。
func RenderHelp() string {
	return strings.Join([]string{
		"=========== 可用命令 ===========",
		"  /help         显示本帮助",
		"  /top [n]      今日活跃榜前 n 名（默认 5，上限 20）",
		"  /rank         我的今日榜与总榜名次",
		"  /me           我的资料",
		"  /nick <名字>  修改昵称（1-16 字符）",
		"  /quit         退出聊天室",
		"  以 // 开头的文本按普通消息发送",
		"================================",
	}, "\n")
}
