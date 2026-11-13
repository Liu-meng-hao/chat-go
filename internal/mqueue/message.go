// Package mqueue 实现基于 Redis Stream 的异步消息队列：阻塞入队、批量 XADD、至少一次消费与死信。
package mqueue

import (
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"walk-go/internal/store/mysql"
)

// ErrClosed 表示生产者已进入停机排空阶段，不再接受新消息。
var ErrClosed = errors.New("消息队列已关闭")

/**
 * @description 一条待持久化的消息事件。
 * @property {string} MsgID - ULID，幂等键
 * @property {uint64} UserID - 发送者 id
 * @property {string} UserName - 展示名快照
 * @property {string} Content - 正文
 * @property {uint8} Kind - 0 聊天 / 1 系统 / 2 离线补发
 * @property {int64} TS - 毫秒时间戳，落库时还原 created_at
 */
type Event struct {
	MsgID    string
	UserID   uint64
	UserName string
	Content  string
	Kind     uint8
	TS       int64
}

// Time 返回事件发生时间。
func (e Event) Time() time.Time { return time.UnixMilli(e.TS) }

// ToMessage 转换为落库行。
func (e Event) ToMessage() mysql.Message {
	return mysql.Message{
		MsgID:      e.MsgID,
		SenderID:   e.UserID,
		SenderName: e.UserName,
		Content:    e.Content,
		Kind:       e.Kind,
		CreatedAt:  e.Time(),
	}
}

// ToValues 转换为 XADD 字段。
func (e Event) ToValues() map[string]any {
	return map[string]any{
		"v":       "1",
		"msg_id":  e.MsgID,
		"uid":     strconv.FormatUint(e.UserID, 10),
		"uname":   e.UserName,
		"content": e.Content,
		"kind":    strconv.FormatUint(uint64(e.Kind), 10),
		"ts":      strconv.FormatInt(e.TS, 10),
		"room":    "lobby",
	}
}

// EventFromMessage 把 Stream 条目还原为事件。
func EventFromMessage(m redis.XMessage) (Event, bool) {
	msgID, ok := stringField(m.Values, "msg_id")
	if !ok || msgID == "" {
		return Event{}, false
	}
	uid, _ := strconv.ParseUint(stringValue(m.Values, "uid"), 10, 64)
	kind, _ := strconv.ParseUint(stringValue(m.Values, "kind"), 10, 8)
	ts, _ := strconv.ParseInt(stringValue(m.Values, "ts"), 10, 64)
	if ts == 0 {
		ts = time.Now().UnixMilli()
	}
	return Event{
		MsgID:    msgID,
		UserID:   uid,
		UserName: stringValue(m.Values, "uname"),
		Content:  stringValue(m.Values, "content"),
		Kind:     uint8(kind),
		TS:       ts,
	}, true
}

func stringField(values map[string]any, key string) (string, bool) {
	v, ok := values[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

func stringValue(values map[string]any, key string) string {
	s, _ := stringField(values, key)
	return s
}
