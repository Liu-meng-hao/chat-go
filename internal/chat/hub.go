// Package chat 实现聊天室的内存领域核心：在线成员管理、网名注册与消息广播。
// 不依赖网络与数据库，可用 go test -race 做确定性并发验证。
package chat

import (
	"fmt"
	"log"
	"sync"
)

/**
 * @description 客户端输出通道，由会话层创建并持有读端，Hub 持有写端并负责最终关闭。
 */
type Client chan string

/**
 * @description 结构化消息载体，分离身份与内容以支持终端的差异化视图渲染。
 * @property {Client} Owner - 消息发送者的通道，作为唯一身份比对标识；系统消息则赋为 nil。
 * @property {string} Name - 客户端登记的网名。
 * @property {string} Content - 实际产生的消息正文。
 */
type Message struct {
	Owner   Client
	Name    string
	Content string
}

/**
 * @description 聊天室枢纽，聚合全部并发状态：在线成员集合与网名注册表。
 * @details
 * 原因：原实现以包级全局变量（entering/leaving/messages/activeNames/nameMu）承载状态，无法实例化隔离，也就无法做并发单元测试。
 * 实现：状态全部收敛进 Hub 结构体；消息路由经通道单线程化（Run 内无锁），网名注册表用互斥锁保护（注册发生在 Run 之外的会话协程）。
 */
type Hub struct {
	entering chan Client
	leaving  chan Client
	messages chan Message

	names   map[string]bool
	namesMu sync.Mutex
}

func NewHub() *Hub {
	return &Hub{
		entering: make(chan Client),
		leaving:  make(chan Client),
		messages: make(chan Message),
		names:    make(map[string]bool),
	}
}

/**
 * @description 抢占式注册网名。
 * @param {string} name - 待注册的用户名
 * @return {bool} false 表示该名字已被占用
 * @details 同一账号同时只能在线一处，查询与写入必须在同一把锁内完成。
 */
func (h *Hub) RegisterName(name string) bool {
	h.namesMu.Lock()
	defer h.namesMu.Unlock()
	if h.names[name] {
		return false
	}
	h.names[name] = true
	return true
}

/**
 * @description 释放网名，使其重新进入可用池。
 */
func (h *Hub) UnregisterName(name string) {
	h.namesMu.Lock()
	delete(h.names, name)
	h.namesMu.Unlock()
}

/**
 * @description 将客户端纳入广播集合。
 */
func (h *Hub) Enter(c Client) { h.entering <- c }

/**
 * @description 将客户端移出广播集合并关闭其输出通道。
 */
func (h *Hub) Leave(c Client) { h.leaving <- c }

/**
 * @description 发送系统级广播（成员进出通知等）。
 */
func (h *Hub) BroadcastSystem(content string) {
	h.messages <- Message{Content: content}
}

/**
 * @description 发送用户消息，owner 用于差异化渲染与免回显比对。
 */
func (h *Hub) Broadcast(owner Client, name, content string) {
	h.messages <- Message{Owner: owner, Name: name, Content: content}
}

/**
 * @description 广播中心主循环，负责全局状态路由与 UI 排版策略执行。
 * @details
 * 遍历所有在线客户端，通过比对 channel 内存地址判定消息归属：系统广播固定缩进，发信人本人右对齐，他人左对齐。
 * 发送采用非阻塞策略：某客户端信箱塞满时丢弃该条消息，用单体轻微数据丢失换取全局高可用。
 */
func (h *Hub) Run() {
	clients := make(map[Client]bool)
	for {
		select {
		case msg := <-h.messages:
			for cli := range clients {
				// 单行注释：分离排版逻辑与网络发送逻辑，预先在内存中将视图字符串拼装完成。
				var finalMsg string
				switch {
				case msg.Owner == nil:
					finalMsg = fmt.Sprintf("           [系统] %s", msg.Content)
				case cli == msg.Owner:
					finalMsg = fmt.Sprintf("%50s", msg.Content+" :[我]")
				default:
					finalMsg = fmt.Sprintf("%s: %s", msg.Name, msg.Content)
				}

				// 单行注释：信箱已满则触发非阻塞降级，静默丢弃，保证循环顺畅进入下一个客户端。
				select {
				case cli <- finalMsg:
				default:
					log.Printf("警告: 检测到慢客户端，已丢弃一条消息")
				}
			}
		case cli := <-h.entering:
			clients[cli] = true
		case cli := <-h.leaving:
			delete(clients, cli)
			close(cli)
		}
	}
}
