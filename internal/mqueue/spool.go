package mqueue

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"walk-go/internal/store/mysql"
)

/**
 * @description 停机兜底落盘：Redis 与 MySQL 同时不可用时，把事件写入本地 JSONL，下次启动重放。
 */
type Spool struct {
	dir string
	mu  sync.Mutex
}

// NewSpool 构造落盘器；目录为空时返回 nil，调用方需判空。
func NewSpool(dir string) *Spool {
	if strings.TrimSpace(dir) == "" {
		return nil
	}
	return &Spool{dir: dir}
}

// Append 追加一批事件到新的 spool 文件。
func (s *Spool) Append(events []Event) error {
	if s == nil || len(events) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	name := filepath.Join(s.dir, fmt.Sprintf("spool-%d.jsonl", time.Now().UnixNano()))
	f, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	w := bufio.NewWriter(f)
	for _, ev := range events {
		line, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if _, err := w.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	return w.Flush()
}

/**
 * @description 重放 spool 目录下的全部 *.jsonl，成功后改名为 *.done。
 * @param {Sink} sink - 落库目标（通常是 MySQL 存储）
 * @return {int} 重放的消息条数
 */
func (s *Spool) Replay(ctx context.Context, sink Sink) (int, error) {
	if s == nil {
		return 0, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	files, err := filepath.Glob(filepath.Join(s.dir, "*.jsonl"))
	if err != nil {
		return 0, err
	}
	sort.Strings(files)

	total := 0
	for _, name := range files {
		events, err := readSpoolFile(name)
		if err != nil {
			return total, err
		}
		if len(events) == 0 {
			_ = os.Rename(name, strings.TrimSuffix(name, ".jsonl")+".done")
			continue
		}
		msgs := make([]mysql.Message, 0, len(events))
		for _, ev := range events {
			msgs = append(msgs, ev.ToMessage())
		}
		if err := sink.InsertMessages(ctx, msgs); err != nil {
			return total, err
		}
		if err := os.Rename(name, strings.TrimSuffix(name, ".jsonl")+".done"); err != nil {
			return total, err
		}
		total += len(events)
	}
	return total, nil
}

func readSpoolFile(name string) ([]Event, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []Event
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			continue // 单行注释：损坏行跳过，不阻塞其余消息重放。
		}
		out = append(out, ev)
	}
	return out, scanner.Err()
}
