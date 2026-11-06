package chat

import (
	"strings"
	"sync"
	"testing"
	"time"
)

/**
 * @description 带超时的单条接收，防止 Hub 异常时测试永久挂起。
 */
func recv(t *testing.T, c Client) string {
	t.Helper()
	select {
	case msg := <-c:
		return msg
	case <-time.After(2 * time.Second):
		t.Fatal("等待消息超时")
		return ""
	}
}

/**
 * @description 注册客户端并等待 Enter 真正生效。
 * @details
 * entering 与 messages 是两条独立通道，select 命中顺序不确定；用系统广播作为屏障反复探测，
 * 直到客户端实际收到消息，证明其已进入广播集合。
 */
func mustEnter(t *testing.T, h *Hub, c Client) {
	t.Helper()
	h.Enter(c)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		h.BroadcastSystem("join-barrier")
		select {
		case <-c:
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatal("Enter 未在限定时间内生效")
}

/**
 * @description 排空通道中残留的屏障消息，保证后续断言读到的是目标消息。
 */
func drain(c Client) {
	for {
		select {
		case <-c:
		default:
			return
		}
	}
}

func TestBroadcastRendersPerViewer(t *testing.T) {
	h := NewHub()
	go h.Run()

	sender, other := make(Client, 16), make(Client, 16)
	mustEnter(t, h, sender)
	mustEnter(t, h, other)
	// 单行注释：mustEnter 阶段的屏障消息会被双方通道各收到一份，断言前必须排空。
	drain(sender)
	drain(other)

	h.Broadcast(sender, "alice", "你好")

	if got := recv(t, sender); !strings.HasSuffix(got, "你好 :[我]") {
		t.Errorf("本人视图应以 内容 :[我] 结尾，实际: %q", got)
	}
	if got := recv(t, other); got != "alice: 你好" {
		t.Errorf("他人视图应为 name: content，实际: %q", got)
	}

	h.BroadcastSystem("alice 加入了聊天室")
	if got := recv(t, other); !strings.Contains(got, "[系统]") {
		t.Errorf("系统消息应含 [系统] 前缀，实际: %q", got)
	}
}

func TestNameRegistry(t *testing.T) {
	h := NewHub()
	if !h.RegisterName("alice") {
		t.Fatal("首次注册应成功")
	}
	if h.RegisterName("alice") {
		t.Fatal("重复注册应被拒绝")
	}
	h.UnregisterName("alice")
	if !h.RegisterName("alice") {
		t.Fatal("注销后应可再次注册")
	}
}

func TestConcurrentEnterLeaveBroadcast(t *testing.T) {
	h := NewHub()
	go h.Run()

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := make(Client, 256)
			h.Enter(c)
			h.Broadcast(c, "user", "msg")
			h.BroadcastSystem("system")
			h.Leave(c)
			// 单行注释：排空直到 Hub 关闭通道，验证关闭路径不丢 panic。
			for range c {
			}
		}()
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("并发进出与广播发生死锁")
	}
}
