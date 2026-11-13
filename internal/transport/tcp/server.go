// Package tcp 提供聊天室的 TCP 接入层：监听、并发准入、命令分发与单连接会话生命周期。
package tcp

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"walk-go/internal/account"
	"walk-go/internal/activity"
	"walk-go/internal/chat"
	"walk-go/internal/idgen"
	"walk-go/internal/lineproto"
	"walk-go/internal/mqueue"
	"walk-go/internal/store/mysql"
	"walk-go/internal/user"
)

/**
 * @description TCP 服务端，聚合接入层所需的全部协作者。
 */
type Server struct {
	Addr        string
	Hub         *chat.Hub
	Account     *account.Service
	Users       *user.Service
	Rank        *activity.Ranker
	Presence    *user.Presence
	Queue       *mqueue.Producer
	DB          *mysql.Store
	Max         int
	SessionIdle time.Duration

	sem      chan struct{}
	listener net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closing  atomic.Bool
	baseCtx  context.Context
	baseStop context.CancelFunc
}

/**
 * @description 启动监听并进入 Accept 主循环。
 * @details
 * 限流采用非阻塞准入：直接阻塞等待令牌会卡死整个 Accept 循环，其他用户连拒绝提示都收不到；
 * select + default 实现试探性占位，桶满则直接写入拒绝文本并断开。
 */
func (s *Server) ListenAndServe() error {
	if s.Max <= 0 {
		s.Max = 100
	}
	if s.SessionIdle <= 0 {
		s.SessionIdle = 90 * time.Second
	}
	s.sem = make(chan struct{}, s.Max)
	s.baseCtx, s.baseStop = context.WithCancel(context.Background())
	s.conns = make(map[net.Conn]struct{})

	listener, err := net.Listen("tcp", s.Addr)
	if err != nil {
		return err
	}
	s.listener = listener
	defer listener.Close()

	if s.closing.Load() {
		return nil
	}
	fmt.Println("聊天室服务端已启动，监听地址:", s.Addr)

	for {
		conn, err := listener.Accept()
		if err != nil {
			if s.closing.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			log.Print(err)
			continue
		}
		select {
		case s.sem <- struct{}{}:
			s.track(conn)
			s.wg.Add(1)
			go s.handleConn(conn)
		default:
			_ = conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
			fmt.Fprintln(conn, "系统提示: 当前聊天室人数已满，请稍后再试。")
			conn.Close()
		}
	}
}

/**
 * @description 停机：停 Accept → 通知在线会话 → 等待退出 → 超时强制断开。
 */
func (s *Server) Shutdown(ctx context.Context) error {
	s.closing.Store(true)
	if s.baseStop != nil {
		s.baseStop()
	}
	if s.listener != nil {
		_ = s.listener.Close()
	}

	s.mu.Lock()
	for conn := range s.conns {
		// 单行注释：写通知必须带超时，否则不读数据的客户端会让 Shutdown 永久卡在 Fprintln。
		_ = conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
		fmt.Fprintln(conn, "[系统] 服务端维护中，即将断开连接")
		// 单行注释：把读超时提前到 300ms，让空闲会话的 ReadLine 尽快返回并走到停机分支。
		_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		for conn := range s.conns {
			_ = conn.Close()
		}
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *Server) track(conn net.Conn) {
	s.mu.Lock()
	s.conns[conn] = struct{}{}
	s.mu.Unlock()
}

func (s *Server) untrack(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
}

/**
 * @description 处理单客户端生命周期。
 */
func (s *Server) handleConn(conn net.Conn) {
	defer func() {
		s.untrack(conn)
		<-s.sem
		s.wg.Done()
	}()
	defer conn.Close()

	ch := make(chat.Client, 256)
	writeDone := make(chan struct{})
	go func() {
		clientWriter(conn, ch)
		close(writeDone)
	}()

	ctx, cancel := context.WithCancel(s.baseCtx)
	defer cancel()

	reader := lineproto.NewReader(conn, lineproto.MaxLineBytes)

	// 单行注释：账号认证准入阶段——身份取自持久化的账号；断线或用户放弃则直接结束本次接待。
	identity, ok := s.authenticate(ctx, conn, ch, reader)
	if !ok {
		close(ch)
		<-writeDone
		return
	}
	if identity.Status != 0 {
		send(ch, "系统提示: 该账号已被限制发言，请联系管理员")
		close(ch)
		<-writeDone
		return
	}

	now := time.Now()
	name := identity.DisplayName()
	if !s.Hub.Join(chat.Member{ID: identity.ID, Name: name, Out: ch}) {
		send(ch, "系统提示: 该账号已在其他终端登录，请先退出")
		close(ch)
		<-writeDone
		return
	}

	sess := &session{
		id:       identity.ID,
		username: identity.Username,
		name:     name,
		out:      ch,
		loginAt:  now,
		status:   identity.Status,
	}

	// 单行注释：登录副作用全部容错——认证已成功，不应该因为一次统计写失败把用户踢下线。
	if err := s.DB.TouchLogin(ctx, identity.ID, now); err != nil {
		log.Printf("记录登录时间失败 (id=%d): %v", identity.ID, err)
	}
	if granted, err := s.Rank.LoginBonus(ctx, identity.ID, now); err == nil && granted {
		s.Rank.AddScore(identity.ID, activity.ScorePerLogin)
		if err := s.DB.MarkLoginBonus(ctx, identity.ID, now); err != nil {
			log.Printf("记录首登加分失败 (id=%d): %v", identity.ID, err)
		}
	}
	if sid, err := s.DB.OpenSession(ctx, identity.ID, clientIP(conn), now); err != nil {
		log.Printf("记录会话失败 (id=%d): %v", identity.ID, err)
	} else {
		sess.dbSessionID = sid
	}
	_ = s.Presence.Touch(ctx, identity.ID)
	s.Users.Prewarm(ctx, identity.ID)

	s.Hub.BroadcastSystem(name + " 加入了聊天室")
	s.Hub.Enter(ch)
	send(ch, "           [系统] 加入成功，输入 /help 查看命令")

	hbDone := make(chan struct{})
	go sess.heartbeat(s.baseCtx, s, hbDone)

	reason := mysql.CloseNetwork
	defer func() {
		close(hbDone)
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cleanupCancel()

		_ = s.Presence.Leave(cleanupCtx, sess.id)
		s.Hub.Leave(ch)
		s.Hub.BroadcastSystem(sess.name + " 离开了聊天室")

		if sess.dbSessionID > 0 {
			duration := uint32(time.Since(sess.loginAt).Seconds())
			if err := s.DB.CloseSession(cleanupCtx, sess.dbSessionID, time.Now(), duration, reason); err != nil {
				log.Printf("结算会话失败 (id=%d): %v", sess.id, err)
			}
		}
		if online := sess.onlineSeconds.Load(); online > 0 {
			if err := s.DB.AddCounters(cleanupCtx, sess.id, 0, uint64(online)); err != nil {
				log.Printf("累加在线时长失败 (id=%d): %v", sess.id, err)
			}
			if err := s.DB.AddActivityOnlineSeconds(cleanupCtx, sess.id, now, uint32(online)); err != nil {
				log.Printf("累加活跃度在线秒失败 (id=%d): %v", sess.id, err)
			}
		}
		if err := s.DB.TouchSeen(cleanupCtx, sess.id, time.Now()); err != nil {
			log.Printf("刷新最近活跃失败 (id=%d): %v", sess.id, err)
		}
	}()

	// 单行注释：核心读取循环；读超时视为心跳窗口，刷新在线状态后继续，不主动断开。
	for {
		readWindow := s.SessionIdle
		if s.closing.Load() {
			// 单行注释：停机后任何重新进入的读取都只给 300ms，避免会话把停机拖满整个预算。
			readWindow = 300 * time.Millisecond
		}
		_ = conn.SetReadDeadline(time.Now().Add(readWindow))
		line, truncated, err := reader.ReadLine()
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				// 单行注释：正常读超时只是一次心跳；停机期间的超时说明该退出了。
				if s.closing.Load() {
					reason = mysql.CloseShutdown
					break
				}
				_ = s.Presence.Touch(ctx, sess.id)
				continue
			}
			break
		}
		if s.closing.Load() {
			reason = mysql.CloseShutdown
			break
		}
		_ = s.Presence.Touch(ctx, sess.id)

		if truncated {
			line += " [系统拦截: 发送内容超长，已执行静默截断]"
		}
		if line == "" {
			continue
		}

		if cmd, isCmd := chat.Parse(line); isCmd {
			if s.handleCommand(ctx, sess, cmd) {
				reason = mysql.CloseNormal
				break
			}
			continue
		}

		// 单行注释：禁言/封禁状态以登录时读入内存的值为准，每次发言前比对，不依赖缓存。
		if sess.status != 0 {
			send(ch, "系统提示: 该账号已被限制发言，请联系管理员")
			continue
		}

		content := chat.Unescape(line)
		canScore := s.Rank.Enabled() && s.Rank.AllowMessage(ctx, sess.id, content)

		// 单行注释：先入队、后广播——保证“用户看到的”一定已进入持久化通道。
		ev := mqueue.Event{
			MsgID:    idgen.New(),
			UserID:   sess.id,
			UserName: sess.name,
			Content:  content,
			Kind:     0,
			TS:       time.Now().UnixMilli(),
		}
		if err := s.Queue.Enqueue(ctx, ev); err != nil {
			if errors.Is(err, mqueue.ErrClosed) {
				send(ch, "系统提示: 服务端维护中，请稍后重新连接")
				reason = mysql.CloseShutdown
				break
			}
			if ctx.Err() != nil {
				reason = mysql.CloseShutdown
				break
			}
			send(ch, "系统提示: 服务繁忙，请稍后重试")
			continue
		}

		s.Hub.BroadcastMessage(chat.Message{
			ID:      ev.MsgID,
			Kind:    chat.KindChat,
			Owner:   ch,
			UserID:  sess.id,
			Name:    sess.name,
			Content: content,
			At:      time.Now(),
		})

		if canScore {
			delta := activity.ClampDaily(sess.dailyMessageScore, activity.ScorePerMessage)
			if delta > 0 {
				s.Rank.AddScore(sess.id, delta)
				sess.dailyMessageScore += delta
			}
		}
	}
}

/**
 * @description 向会话输出通道非阻塞投递一行文本。
 */
func send(ch chat.Client, text string) {
	select {
	case ch <- text:
	default:
		log.Printf("警告: 会话输出缓冲已满，丢弃一条提示")
	}
}

/**
 * @description 登录/注册交互循环，返回通过认证的身份。
 * @details 认证失败允许原地重试；格式校验先于数据库访问完成，避免为非法输入空耗 bcrypt 算力。
 */
func (s *Server) authenticate(ctx context.Context, conn net.Conn, out chan<- string, reader *lineproto.Reader) (*account.Identity, bool) {
	for {
		out <- "请选择操作: [1] 登录  [2] 注册"
		choice, ok := s.readInputLine(conn, reader)
		if !ok {
			return nil, false
		}

		switch choice {
		case "1":
			username, password, ok := s.readCredentials(conn, out, reader)
			if !ok {
				return nil, false
			}
			identity, err := s.Account.Login(ctx, username, password)
			if err != nil {
				if errors.Is(err, account.ErrBadCredentials) {
					// 单行注释：账号不存在与密码错误共用同一句提示，避免攻击者据此枚举有效用户名。
					out <- "系统提示: 用户名或密码错误"
				} else {
					log.Printf("登录查询失败 (%s): %v", username, err)
					out <- "系统提示: 服务暂不可用，请稍后重试"
				}
				continue
			}
			return identity, true

		case "2":
			username, password, ok := s.readCredentials(conn, out, reader)
			if !ok {
				return nil, false
			}
			identity, err := s.Account.Register(ctx, username, password)
			if err != nil {
				if errors.Is(err, account.ErrUsernameTaken) {
					out <- "系统提示: 该用户名已被注册，请更换或改用登录"
				} else {
					log.Printf("注册写入失败 (%s): %v", username, err)
					out <- "系统提示: 服务暂不可用，请稍后重试"
				}
				continue
			}
			return identity, true

		default:
			out <- "系统提示: 无效的选项，请输入 1 或 2"
		}
	}
}

/**
 * @description 认证阶段的读行，每次读都续上超时，避免未登录连接长期占用准入名额。
 */
func (s *Server) readInputLine(conn net.Conn, reader *lineproto.Reader) (string, bool) {
	_ = conn.SetReadDeadline(time.Now().Add(s.SessionIdle))
	line, _, err := reader.ReadLine()
	if err != nil {
		return "", false
	}
	return line, true
}

/**
 * @description 采集并校验一组用户名与密码输入。
 * @details 任一字段不合法即回到用户名重新采集，保证用户无需重连即可修正输入。
 */
func (s *Server) readCredentials(conn net.Conn, out chan<- string, reader *lineproto.Reader) (string, string, bool) {
	for {
		out <- "请输入用户名 (3-32 位字母、数字或下划线):"
		username, ok := s.readInputLine(conn, reader)
		if !ok {
			return "", "", false
		}
		if !account.ValidUsername(username) {
			out <- "系统提示: 用户名格式不合法，需为 3-32 位字母、数字或下划线"
			continue
		}

		out <- "请输入密码 (6-72 位):"
		password, ok := s.readInputLine(conn, reader)
		if !ok {
			return "", "", false
		}
		if !account.ValidPassword(password) {
			out <- "系统提示: 密码长度需在 6-72 位之间"
			continue
		}

		return username, password, true
	}
}

func clientWriter(conn net.Conn, ch chat.Client) {
	for msg := range ch {
		fmt.Fprintln(conn, msg)
	}
}
