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
func mustEnter(t *testing.T, h *Hub, id uint64, name string, c Client) {
	t.Helper()
	if !h.Join(Member{ID: id, Name: name, Out: c}) {
		t.Fatalf("注册用户 %d 失败", id)
	}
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
	mustEnter(t, h, 1, "alice", sender)
	mustEnter(t, h, 2, "bob", other)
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

func TestRawMessageIsNotAligned(t *testing.T) {
	h := NewHub()
	go h.Run()

	c := make(Client, 16)
	mustEnter(t, h, 1, "alice", c)
	drain(c)

	h.BroadcastRaw("=========== 榜单 ===========\n 1. alice 3 分")
	want := "=========== 榜单 ===========\n 1. alice 3 分"
	if got := recv(t, c); got != want {
		t.Errorf("原样消息不应被排版修改，实际: %q", got)
	}
}

func TestJoinRegistry(t *testing.T) {
	h := NewHub()
	ch := make(Client, 4)
	if !h.Join(Member{ID: 1, Name: "alice", Out: ch}) {
		t.Fatal("首次注册应成功")
	}
	if h.Join(Member{ID: 1, Name: "alice2", Out: make(Client, 4)}) {
		t.Fatal("同一 userID 二次注册应被拒绝")
	}
	if !h.Join(Member{ID: 2, Name: "alice", Out: make(Client, 4)}) {
		t.Fatal("不同 userID 允许同名展示")
	}
	h.SetName(1, "alice-new")
	if got := h.NameOf(1); got != "alice-new" {
		t.Errorf("改昵称后注册表应为新名，实际: %q", got)
	}
}

func TestConcurrentEnterLeaveBroadcast(t *testing.T) {
	h := NewHub()
	go h.Run()

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			c := make(Client, 256)
			if !h.Join(Member{ID: id, Name: "user", Out: c}) {
				return
			}
			h.Enter(c)
			h.Broadcast(c, "user", "msg")
			h.BroadcastSystem("system")
			h.Leave(c)
			for range c {
			}
		}(uint64(i + 1))
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("并发进出与广播发生死锁")
	}
}
