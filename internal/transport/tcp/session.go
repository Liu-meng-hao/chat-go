package tcp

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"walk-go/internal/activity"
	"walk-go/internal/chat"
)

/**
 * @description 单次登录的会话状态。
 * @property {int64} dbSessionID - user_sessions 主键，退出时结算
 * @property {atomic.Int64} onlineSeconds - 心跳累计在线秒数
 * @property {int64} dailyMessageScore - 当日消息分累计（用于日上限），仅读循环协程访问
 */
type session struct {
	id          uint64
	username    string
	name        string
	out         chat.Client
	dbSessionID int64
	loginAt     time.Time
	status      uint8

	onlineSeconds     atomic.Int64
	dailyMessageScore int64
}

// displayName 返回当前展示名。
func (s *session) displayName() string { return s.name }

/**
 * @description 心跳协程：每 60s 刷新在线状态并累计在线分钟分。
 * @param {context.Context} baseCtx - 服务端生命周期上下文
 * @param {*Server} srv - 依赖的排名与在线状态服务
 * @param {chan struct{}} done - 会话结束信号
 */
func (s *session) heartbeat(baseCtx context.Context, srv *Server, done <-chan struct{}) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(baseCtx, 2*time.Second)
			_ = srv.Presence.Touch(ctx, s.id)
			srv.Rank.AddScore(s.id, activity.ScorePerOnlineMinute)
			s.onlineSeconds.Add(60)
			cancel()
		case <-done:
			return
		case <-baseCtx.Done():
			return
		}
	}
}

// clientIP 提取远端地址中的 IP 部分，兼容 IPv6。
func clientIP(conn net.Conn) string {
	host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
	if err != nil {
		return conn.RemoteAddr().String()
	}
	return host
}
