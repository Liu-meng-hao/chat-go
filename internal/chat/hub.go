// Package chat 实现聊天室的内存领域核心：在线成员管理、网名注册与消息广播。
// 不依赖网络与数据库，可用 go test -race 做确定性并发验证。
package chat

import (
	"fmt"
	"log"
	"sync"
	"time"
)

/**
 * @description 客户端输出通道，由会话层创建并持有读端，Hub 持有写端并负责最终关闭。
 */
type Client chan string

/**
 * @description 消息类型，决定终端渲染方式。
 */
type Kind int

const (
	// KindChat 普通聊天，保留 50 列右对齐渲染。
	KindChat Kind = iota
	// KindSystem 系统事件，带 [系统] 前缀。
	KindSystem
	// KindRaw 多行原样输出（榜单、/me 等），不做对齐。
	KindRaw
)

/**
 * @description 结构化消息载体，分离身份与内容以支持终端的差异化视图渲染。
 */
type Message struct {
	ID      string
	Kind    Kind
	Owner   Client
	UserID  uint64
	Name    string
	Content string
	At      time.Time
}

/**
 * @description 在线成员描述。
 * @property {uint64} ID - users.id，唯一身份
 * @property {string} Name - 展示名：nickname，空则 username
 * @property {Client} Out - 输出通道
 */
type Member struct {
	ID   uint64
	Name string
	Out  Client
}

/**
 * @description Broadcaster 是广播能力的占位接口。
 * @details 决策 D1：接受单副本部署，不实现 Redis Pub/Sub 扇出；接口只为将来多实例扩展留出替换点。
 */
type Broadcaster interface {
	Broadcast(Message)
}

/**
 * @description 聊天室枢纽，聚合全部并发状态：在线成员集合与身份注册表。
 * @details
 * 状态全部收敛进 Hub 结构体；消息路由经通道单线程化（Run 内无锁），身份注册表用互斥锁保护（注册发生在 Run 之外的会话协程）。
 */
type Hub struct {
	entering chan Client
	leaving  chan Client
	messages chan Message

	mu      sync.Mutex
	members map[uint64]Client // userID → 输出通道
	names   map[uint64]string // userID → 展示名
	owners  map[Client]uint64 // 输出通道 → userID
}

func NewHub() *Hub {
	return &Hub{
		entering: make(chan Client),
		leaving:  make(chan Client),
		messages: make(chan Message),
		members:  make(map[uint64]Client),
		names:    make(map[uint64]string),
		owners:   make(map[Client]uint64),
	}
}

/**
 * @description 以 userID 为键抢占式注册成员。
 * @return {bool} false 表示该账号已在线（对应“该账号已在其他终端登录”）
 * @details 注册键必须是 userID 而非网名：改昵称后仍是同一身份，同名判定也不会失真。
 */
func (h *Hub) Join(m Member) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.members[m.ID]; ok {
		return false
	}
	h.members[m.ID] = m.Out
	h.names[m.ID] = m.Name
	h.owners[m.Out] = m.ID
	return true
}

/**
 * @description 释放成员身份。
 */
func (h *Hub) Leave(c Client) {
	h.leaving <- c
}

/**
 * @description 将已注册成员纳入广播集合。
 */
func (h *Hub) Enter(c Client) { h.entering <- c }

/**
 * @description 更新成员展示名（改昵称后调用）。
 */
func (h *Hub) SetName(uid uint64, name string) {
	h.mu.Lock()
	h.names[uid] = name
	h.mu.Unlock()
}

/**
 * @description 读取成员当前展示名。
 */
func (h *Hub) NameOf(uid uint64) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.names[uid]
}

/**
 * @description 发送系统级广播（成员进出通知等）。
 */
func (h *Hub) BroadcastSystem(content string) {
	h.messages <- Message{Kind: KindSystem, Content: content}
}

/**
 * @description 发送原样多行文本（榜单、资料卡）。
 */
func (h *Hub) BroadcastRaw(content string) {
	h.messages <- Message{Kind: KindRaw, Content: content}
}

/**
 * @description 发送用户消息，owner 用于差异化渲染与免回显比对。
 */
func (h *Hub) Broadcast(owner Client, name, content string) {
	h.messages <- Message{Kind: KindChat, Owner: owner, Name: name, Content: content}
}

/**
 * @description 发送完整消息结构，携带身份与时间信息。
 */
func (h *Hub) BroadcastMessage(msg Message) {
	h.messages <- msg
}

/**
 * @description 广播中心主循环，负责全局状态路由与 UI 排版策略执行。
 * @details
 * 遍历所有在线客户端，通过比对 channel 内存地址判定消息归属：系统广播固定缩进，发信人本人右对齐，他人左对齐。
 * 发送采用非阻塞策略：某客户端信箱塞满时丢弃该条推送（消息已先入持久化队列，丢的是推送而非数据）。
 */
func (h *Hub) Run() {
	clients := make(map[Client]bool)
	for {
		select {
		case msg := <-h.messages:
			for cli := range clients {
				var finalMsg string
				switch {
				case msg.Kind == KindRaw:
					finalMsg = msg.Content
				case msg.Kind == KindSystem:
					finalMsg = fmt.Sprintf("           [系统] %s", msg.Content)
				case cli == msg.Owner:
					finalMsg = fmt.Sprintf("%50s", msg.Content+" :[我]")
				default:
					finalMsg = fmt.Sprintf("%s: %s", msg.Name, msg.Content)
				}

				// 单行注释：信箱已满则触发非阻塞降级，静默丢弃推送，保证循环顺畅进入下一个客户端。
				select {
				case cli <- finalMsg:
				default:
					log.Printf("警告: 检测到慢客户端，已丢弃一条推送")
				}
			}
		case cli := <-h.entering:
			clients[cli] = true
		case cli := <-h.leaving:
			delete(clients, cli)
			close(cli)
			h.removeOwner(cli)
		}
	}
}

func (h *Hub) removeOwner(c Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if id, ok := h.owners[c]; ok {
		delete(h.owners, c)
		delete(h.members, id)
		delete(h.names, id)
	}
}
