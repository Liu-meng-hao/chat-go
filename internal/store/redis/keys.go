// Package redisstore 的 key 构造点：禁止业务代码出现字符串字面量，改命名一处生效。
package redisstore

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"time"
)

// Prefix 全部业务 key 的统一前缀。
const Prefix = "chat:"

// RankRebuilt 总榜重建互斥锁的 key。
const RankRebuilt = Prefix + "rank:rebuilt"

// Day 返回日榜使用的本地时区日期串。
func Day(t time.Time) string { return t.Format("2006-01-02") }

// RankDay 日榜：member=userID，score=当日活跃分。
func RankDay(t time.Time) string { return Prefix + "rank:day:" + Day(t) }

// RankAll 总榜。
func RankAll() string { return Prefix + "rank:all" }

// RankWeek 周榜（读时由七个日榜合并生成）。
func RankWeek(t time.Time) string {
	y, w := t.ISOWeek()
	return fmt.Sprintf("%srank:week:%04d-W%02d", Prefix, y, w)
}

// DayKeysOfWeek 返回当前周（周一起算）的七个日榜 key。
func DayKeysOfWeek(t time.Time) []string {
	offset := (int(t.Weekday()) + 6) % 7 // 单行注释：周日映射为 6，使周一成为一周起点。
	monday := t.AddDate(0, 0, -offset)
	keys := make([]string, 0, 7)
	for i := 0; i < 7; i++ {
		keys = append(keys, RankDay(monday.AddDate(0, 0, i)))
	}
	return keys
}

// UserProfile 用户资料 HASH。
func UserProfile(id uint64) string { return fmt.Sprintf("%suser:%d", Prefix, id) }

// UserName 用户名到 id 的映射。
func UserName(username string) string { return Prefix + "user:name:" + username }

// UserMiss 空值缓存，防穿透。
func UserMiss(id uint64) string { return fmt.Sprintf("%suser:miss:%d", Prefix, id) }

// Online 在线集合，score=最后心跳 unix 秒。
func Online() string { return Prefix + "online" }

// LoginDaily 每日首登加分去重。
func LoginDaily(id uint64, day string) string {
	return fmt.Sprintf("%slogin:daily:%d:%s", Prefix, id, day)
}

// StreamMsg 消息持久化队列。
func StreamMsg() string { return Prefix + "stream:msg" }

// StreamDLQ 死信队列。
func StreamDLQ() string { return Prefix + "stream:msg:dlq" }

// Offline 离线消息列表。
func Offline(id uint64) string { return fmt.Sprintf("%soffline:%d", Prefix, id) }

// RateLimitMsg 每分钟消息计数。
func RateLimitMsg(id uint64, minute int64) string {
	return fmt.Sprintf("%srl:%d:%d", Prefix, id, minute)
}

// RateLimitDup 相同内容去重。
func RateLimitDup(id uint64, content string) string {
	sum := sha1.Sum([]byte(content))
	return fmt.Sprintf("%srl:dup:%d:%s", Prefix, id, hex.EncodeToString(sum[:]))
}
