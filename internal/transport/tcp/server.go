// Package tcp 提供聊天室的 TCP 接入层：监听、并发准入与单连接会话生命周期。
package tcp

import (
	"errors"
	"fmt"
	"log"
	"net"

	"walk-go/internal/account"
	"walk-go/internal/chat"
	"walk-go/internal/lineproto"
)

// 定义聊天室最大承载人数上限
const MaxClients = 100

/**
 * @description TCP 服务端，聚合接入层所需的全部协作者。
 * @property {string} Addr - 监听地址（容器环境下必须为 0.0.0.0:port）
 * @property {*chat.Hub} Hub - 聊天室枢纽，承载成员管理与广播
 * @property {*account.Service} Account - 账号服务，承载注册与登录
 * @property {chan struct{}} sem - 并发连接令牌桶，限制同时活跃的会话协程数量，防止恶意持续连接导致 OOM
 */
type Server struct {
	Addr    string
	Hub     *chat.Hub
	Account *account.Service

	sem chan struct{}
}

/**
 * @description 启动监听并进入 Accept 主循环。
 * @details
 * 限流采用非阻塞准入：直接阻塞等待令牌会卡死整个 Accept 循环，其他用户连拒绝提示都收不到；
 * select + default 实现试探性占位，桶满则直接写入拒绝文本并断开。
 */
func (s *Server) ListenAndServe() error {
	s.sem = make(chan struct{}, MaxClients)

	listener, err := net.Listen("tcp", s.Addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	fmt.Println("聊天室服务端已启动，监听地址:", s.Addr)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Print(err)
			continue
		}
		select {
		case s.sem <- struct{}{}:
			// 单行注释：成功获取到并发令牌，分配独立协程进行接待
			go s.handleConn(conn)
		default:
			// 单行注释：并发令牌桶已满，快速向对方输出提示后释放该网络连接，保护服务端资源
			fmt.Fprintln(conn, "系统提示: 当前聊天室人数已满，请稍后再试。")
			conn.Close()
		}
	}
}

/**
 * @description 处理单客户端生命周期。
 * @param {net.Conn} conn - 建立的 TCP 连接实例
 */
func (s *Server) handleConn(conn net.Conn) {
	// 单行注释：利用 defer 栈的特性，保证不论是正常退出还是发生运行时 panic 异常断开，都必定会从信号量池中抽走一个元素，归还并发额度。
	defer func() { <-s.sem }()
	// 单行注释：统一在此处关闭连接，确保认证失败等提前 return 的分支也不会泄漏 socket。
	defer conn.Close()
	//给客户加上缓冲池，将同步阻塞切换为异步缓冲与非阻塞降级机制
	ch := make(chat.Client, 256)
	// 单行注释：writeDone 用于确认写协程已把缓冲中的消息全部刷入连接。提前 return 的分支必须等它退出后再让 defer conn.Close() 生效，
	// 单行注释：否则 fmt.Fprintln 与 conn.Close() 形成竞态，客户端只能看到“对端关闭”而收不到提示语。
	writeDone := make(chan struct{})
	go func() {
		clientWriter(conn, ch)
		close(writeDone)
	}()
	// 单行注释：用定长配额（1024 字节）的行协议读取器接管整条连接，从源头上遏制因恶意构造大字节流导致的内存溢出 (OOM)。
	reader := lineproto.NewReader(conn, 1024)

	// 单行注释：账号认证准入阶段——身份取自持久化的账号；断线或用户放弃则直接结束本次接待。
	who, ok := s.authenticate(ch, reader)
	if !ok {
		// 单行注释：认证未通过，关闭输出通道并等待写协程把最后的提示语刷出，defer 负责归还令牌与连接。
		close(ch)
		<-writeDone
		return
	}

	// 单行注释：同一账号同时只能在线一处，交由 Hub 的网名注册表原子裁决。
	if !s.Hub.RegisterName(who) {
		ch <- "系统提示: 该账号已在其他终端登录，请先退出"
		// 单行注释：等待写协程把拒绝提示真正写入连接后再返回，确保第二个客户端能读到原因而非只看到断开。
		close(ch)
		<-writeDone
		return
	}

	s.Hub.BroadcastSystem(who + " 加入了聊天室")
	s.Hub.Enter(ch)
	ch <- "           [系统] 加入成功，请发言"

	// 单行注释：进入核心的聊天读取循环，截断与排空防御已由 lineproto 收敛。
	for {
		content, truncated, err := reader.ReadLine()
		if err != nil {
			break // 单行注释：捕获到真实的断开事件或网络异常，退出循环进入下线清理阶段。
		}

		if truncated {
			// 单行注释：触发截断防御，强行向尾部追加系统警示，以此保障聊天室其余用户的视图知情权。
			content += " [系统拦截: 发送内容超长，已执行静默截断]"
		}

		if len(content) > 0 {
			s.Hub.Broadcast(ch, who, content)
		}
	}

	s.Hub.Leave(ch)
	s.Hub.BroadcastSystem(who + " 离开了聊天室")

	// 单行注释：用户离线，释放网名注册表中的名额，将该名字重新释放入可用池。
	s.Hub.UnregisterName(who)

	// 单行注释：连接由函数入口处的 defer conn.Close() 统一回收，此处不再重复关闭。
}

/**
 * @description 从行协议读取器中读取一行。
 * @param {*lineproto.Reader} reader - 绑定单条连接的读取器
 * @return {string} 清洗后的文本内容
 * @return {bool} false 表示连接已断开（EOF 或网络异常）
 */
func readInputLine(reader *lineproto.Reader) (string, bool) {
	line, _, err := reader.ReadLine()
	if err != nil {
		return "", false
	}
	return line, true
}

/**
 * @description 登录/注册交互循环，返回通过认证的用户名。
 * @param {chan<- string} out - 面向该客户端的输出通道，用于逐步下发交互提示
 * @param {*lineproto.Reader} reader - 该连接对应的读取器
 * @return {string} 认证通过的用户名
 * @return {bool} false 表示连接中断或用户放弃交互
 * @details
 * 原因：认证失败应允许原地重试而非强制重连，因此需要一个阻塞式的交互循环。
 * 实现：菜单分流为登录与注册两条支路；格式校验先于数据库访问完成，避免为非法输入白建连接、空耗 bcrypt 算力。
 */
func (s *Server) authenticate(out chan<- string, reader *lineproto.Reader) (string, bool) {
	for {
		out <- "请选择操作: [1] 登录  [2] 注册"
		choice, ok := readInputLine(reader)
		if !ok {
			return "", false
		}

		switch choice {
		case "1":
			username, password, ok := readCredentials(out, reader)
			if !ok {
				return "", false
			}
			if err := s.Account.Login(username, password); err != nil {
				if errors.Is(err, account.ErrBadCredentials) {
					// 单行注释：账号不存在与密码错误共用同一句提示，避免攻击者据此枚举有效用户名。
					out <- "系统提示: 用户名或密码错误"
				} else {
					log.Printf("登录查询失败 (%s): %v", username, err)
					out <- "系统提示: 服务暂不可用，请稍后重试"
				}
				continue
			}
			return username, true

		case "2":
			username, password, ok := readCredentials(out, reader)
			if !ok {
				return "", false
			}
			if err := s.Account.Register(username, password); err != nil {
				if errors.Is(err, account.ErrUsernameTaken) {
					out <- "系统提示: 该用户名已被注册，请更换或改用登录"
				} else {
					log.Printf("注册写入失败 (%s): %v", username, err)
					out <- "系统提示: 服务暂不可用，请稍后重试"
				}
				continue
			}
			return username, true

		default:
			out <- "系统提示: 无效的选项，请输入 1 或 2"
		}
	}
}

/**
 * @description 采集并校验一组用户名与密码输入。
 * @param {chan<- string} out - 面向该客户端的输出通道
 * @param {*lineproto.Reader} reader - 该连接对应的读取器
 * @return {string} 合法的用户名
 * @return {string} 合法的明文密码
 * @return {bool} false 表示连接中断
 * @details 任一字段不合法即回到用户名重新采集，保证用户无需重连即可修正输入。
 */
func readCredentials(out chan<- string, reader *lineproto.Reader) (string, string, bool) {
	for {
		out <- "请输入用户名 (3-32 位字母、数字或下划线):"
		username, ok := readInputLine(reader)
		if !ok {
			return "", "", false
		}
		if !account.ValidUsername(username) {
			out <- "系统提示: 用户名格式不合法，需为 3-32 位字母、数字或下划线"
			continue
		}

		// 单行注释：密码同样以行读取。当前方案接受明文传输，故不做终端回显遮蔽。
		out <- "请输入密码 (6-72 位):"
		password, ok := readInputLine(reader)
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
