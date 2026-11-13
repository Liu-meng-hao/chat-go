package tcp

import (
	"context"
	"errors"
	"log"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"walk-go/internal/activity"
	"walk-go/internal/chat"
	"walk-go/internal/user"
)

/**
 * @description 分发一条已解析的命令。
 * @return {bool} true 表示要求结束会话（/quit）
 */
func (s *Server) handleCommand(ctx context.Context, sess *session, cmd chat.Command) bool {
	switch cmd.Name {
	case "quit":
		send(sess.out, "系统提示: 正在退出聊天室")
		return true
	case "help":
		send(sess.out, chat.RenderHelp())
	case "top":
		s.handleTop(ctx, sess, cmd.Args)
	case "rank":
		s.handleRank(ctx, sess)
	case "me":
		s.handleMe(ctx, sess)
	case "nick":
		s.handleNick(ctx, sess, cmd.Args)
	default:
		send(sess.out, "系统提示: 未知命令，输入 /help 查看可用命令")
	}
	return false
}

func (s *Server) handleTop(ctx context.Context, sess *session, args []string) {
	n := 5
	if len(args) > 0 {
		if v, err := strconv.Atoi(args[0]); err == nil {
			n = v
		}
	}
	if n <= 0 {
		n = 5
	}
	if n > 20 {
		n = 20
	}
	if !s.Rank.Enabled() {
		send(sess.out, "系统提示: 排名服务暂不可用，请稍后重试")
		return
	}

	entries, err := s.Rank.Top(ctx, activity.BoardDay, n)
	if err != nil {
		log.Printf("查询排行榜失败: %v", err)
		send(sess.out, "系统提示: 排名服务暂不可用，请稍后重试")
		return
	}
	ids := make([]uint64, 0, len(entries))
	for _, e := range entries {
		ids = append(ids, e.UserID)
	}
	profiles, err := s.Users.Profiles(ctx, ids)
	if err != nil {
		log.Printf("批量补全资料失败: %v", err)
		send(sess.out, "系统提示: 资料服务暂不可用，请稍后重试")
		return
	}
	online := s.Presence.OnlineFlags(ctx, ids)

	rows := make([]chat.RankRow, 0, len(entries))
	for i, e := range entries {
		name := "用户#" + strconv.FormatUint(e.UserID, 10)
		if p, ok := profiles[e.UserID]; ok {
			name = p.DisplayName()
		}
		rows = append(rows, chat.RankRow{Rank: i + 1, Name: name, Score: e.Score, Online: online[e.UserID]})
	}
	send(sess.out, chat.RenderTop("今日", rows)+"\n"+s.topFooter(ctx, sess))
}

/**
 * @description 生成榜单尾部的“我的名次/追赶差距”提示。
 * @details 只额外查询自己与前一名，避免为了尾行拉取整张榜。
 */
func (s *Server) topFooter(ctx context.Context, sess *session) string {
	myRank, myScore, err := s.Rank.MyRank(ctx, activity.BoardDay, sess.id)
	if err != nil {
		return ""
	}
	switch {
	case myRank <= 0:
		return "你尚未上榜，发一条有效消息即可上榜"
	case myRank == 1:
		return "你目前第 1 名，今日 " + strconv.FormatInt(myScore, 10) + " 分，继续保持！"
	}
	above, ok, err := s.Rank.EntryAt(ctx, activity.BoardDay, myRank-2)
	if err != nil || !ok {
		return "你目前第 " + strconv.FormatInt(myRank, 10) + " 名，今日 " + strconv.FormatInt(myScore, 10) + " 分"
	}
	diff := above.Score - myScore + 1
	need := (diff + activity.ScorePerMessage - 1) / activity.ScorePerMessage
	return "你目前第 " + strconv.FormatInt(myRank, 10) + " 名，今日 " + strconv.FormatInt(myScore, 10) +
		" 分，再发 " + strconv.FormatInt(need, 10) + " 条消息可超越第 " + strconv.FormatInt(myRank-1, 10) + " 名"
}

func (s *Server) handleRank(ctx context.Context, sess *session) {
	if !s.Rank.Enabled() {
		send(sess.out, "系统提示: 排名服务暂不可用，请稍后重试")
		return
	}
	dayRank, dayScore, err := s.Rank.MyRank(ctx, activity.BoardDay, sess.id)
	if err != nil {
		log.Printf("查询今日名次失败: %v", err)
		send(sess.out, "系统提示: 排名服务暂不可用，请稍后重试")
		return
	}
	allRank, allScore, err := s.Rank.MyRank(ctx, activity.BoardAll, sess.id)
	if err != nil {
		log.Printf("查询总榜名次失败: %v", err)
		send(sess.out, "系统提示: 排名服务暂不可用，请稍后重试")
		return
	}
	send(sess.out, chat.RenderRank(dayRank, dayScore, allRank, allScore))
}

func (s *Server) handleMe(ctx context.Context, sess *session) {
	p, err := s.Users.Profile(ctx, sess.id)
	if err != nil {
		if errors.Is(err, user.ErrNotFound) {
			send(sess.out, "系统提示: 用户资料不存在")
			return
		}
		log.Printf("读取资料失败 (id=%d): %v", sess.id, err)
		send(sess.out, "系统提示: 资料服务暂不可用，请稍后重试")
		return
	}
	send(sess.out, chat.RenderMe(chat.ProfileView{
		Username:      p.Username,
		Nickname:      p.Nickname,
		Avatar:        p.AvatarURL,
		Bio:           p.Bio,
		TotalMessages: p.TotalMessages,
		TotalOnline:   p.TotalOnlineSeconds,
	}))
}

func (s *Server) handleNick(ctx context.Context, sess *session, args []string) {
	if len(args) != 1 || !validNickname(args[0]) {
		send(sess.out, "系统提示: 昵称需为 1-16 个字符，且不含空白与控制字符")
		return
	}
	p, err := s.Users.UpdateNickname(ctx, sess.id, args[0])
	if err != nil {
		log.Printf("修改昵称失败 (id=%d): %v", sess.id, err)
		send(sess.out, "系统提示: 修改昵称失败，请稍后重试")
		return
	}
	sess.name = p.DisplayName()
	s.Hub.SetName(sess.id, sess.name)
	s.Hub.BroadcastSystem(sess.name + " 修改了昵称")
	send(sess.out, "系统提示: 昵称已更新为 "+sess.name)
}

func validNickname(name string) bool {
	n := utf8.RuneCountInString(name)
	if n < 1 || n > 16 {
		return false
	}
	if strings.ContainsAny(name, " \t\r\n") {
		return false
	}
	return !strings.ContainsFunc(name, unicode.IsControl)
}
